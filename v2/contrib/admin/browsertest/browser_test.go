//go:build browsertest

package browsertest

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// deadline is only how long a failed test waits.
const deadline = 30 * time.Second

// browser is a headless Chrome, controlled over the DevTools protocol. Its messages go through two
// pipes, each ends with a zero byte. The browser ends with the pipes, so also with a test binary
// that is killed.
type browser struct {
	cmd *exec.Cmd
	in  *os.File

	mu     sync.Mutex
	last   int
	calls  map[int]chan reply
	pages  map[string]*page // by the ID of their DevTools session
	broken error
}

// reply is a message of the browser: the answer to a call, or an event.
type reply struct {
	ID        int             `json:"id"`
	Method    string          `json:"method"`
	SessionID string          `json:"sessionId"`
	Params    json.RawMessage `json:"params"`
	Result    json.RawMessage `json:"result"`
	Error     *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// chrome returns the path of the browser: $CHROME, else the first one that is installed.
func chrome() (string, error) {
	if path := os.Getenv("CHROME"); path != "" {
		return path, nil
	}
	for _, name := range []string{
		"google-chrome", "chromium", "chrome",
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
	} {
		if path, err := exec.LookPath(name); err == nil {
			return path, nil
		}
	}
	return "", errors.New("no Chrome on PATH; set CHROME to its path")
}

// launch starts a browser that keeps its files in dir.
func launch(dir string) (*browser, error) {
	path, err := chrome()
	if err != nil {
		return nil, err
	}
	args := []string{
		"--headless=new", "--remote-debugging-pipe", "--no-first-run",
		"--window-size=1400,1000", "--user-data-dir=" + filepath.Clean(dir), "about:blank",
	}
	// The UI loads its fonts and icons from two other sites. The tests need only the names of the
	// icons, so they work without a network; a picture needs the icons.
	if os.Getenv(shotsVariable) == "" {
		args = append(args, "--host-resolver-rules=MAP * ~NOTFOUND , EXCLUDE 127.0.0.1")
	}
	commands, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	r, answers, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	b := &browser{cmd: exec.Command(path, args...), in: w, calls: map[int]chan reply{}, pages: map[string]*page{}}
	b.cmd.ExtraFiles = []*os.File{commands, answers} // 3 and 4 in the browser
	if err := b.cmd.Start(); err != nil {
		return nil, err
	}
	_, _ = commands.Close(), answers.Close()
	go b.read(bufio.NewReader(r))
	// The first start on a machine can take minutes: the time of the test binary bounds it.
	for {
		if _, err = b.call("", "Browser.getVersion", nil); !errors.Is(err, errNoAnswer) {
			return b, err
		}
	}
}

func (b *browser) close() error {
	_ = b.in.Close()
	err := b.cmd.Process.Kill()
	_ = b.cmd.Wait()
	return err
}

func (b *browser) read(from *bufio.Reader) {
	for {
		text, err := from.ReadBytes(0)
		var r reply
		if err == nil {
			err = json.Unmarshal(text[:len(text)-1], &r)
		}
		b.mu.Lock()
		if err != nil {
			b.broken = err
			for _, c := range b.calls {
				close(c)
			}
			b.calls = nil
			b.mu.Unlock()
			return
		}
		if c := b.calls[r.ID]; r.ID != 0 && c != nil {
			c <- r
			delete(b.calls, r.ID)
		} else if p := b.pages[r.SessionID]; p != nil && r.Method == "Runtime.exceptionThrown" {
			p.exceptions = append(p.exceptions, string(r.Params))
		}
		b.mu.Unlock()
	}
}

// call sends a command, of a page when session is not empty, and returns its result.
func (b *browser) call(session, method string, params any) (json.RawMessage, error) {
	c := make(chan reply, 1)
	b.mu.Lock()
	if b.broken != nil {
		b.mu.Unlock()
		return nil, b.broken
	}
	b.last++
	b.calls[b.last] = c
	message := map[string]any{"id": b.last, "method": method}
	if params != nil {
		message["params"] = params
	}
	if session != "" {
		message["sessionId"] = session
	}
	text, err := json.Marshal(message)
	if err == nil {
		_, err = b.in.Write(append(text, 0))
	}
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case r, ok := <-c:
		switch {
		case !ok:
			return nil, errors.New("the browser has gone")
		case r.Error != nil:
			return nil, fmt.Errorf("%s: %s", method, r.Error.Message)
		}
		return r.Result, nil
	case <-time.After(deadline):
		return nil, fmt.Errorf("%s: %w", method, errNoAnswer)
	}
}

var errNoAnswer = errors.New("no answer")

// profile is a browser context: pages of one share their storage, pages of two do not.
type profile struct {
	b  *browser
	id string
}

func (b *browser) profile(t *testing.T) profile {
	t.Helper()
	var r struct{ BrowserContextID string }
	b.must(t, "", "Target.createBrowserContext", nil, &r)
	t.Cleanup(func() {
		_, _ = b.call("", "Target.disposeBrowserContext", map[string]any{"browserContextId": r.BrowserContextID})
	})
	return profile{b, r.BrowserContextID}
}

func (b *browser) must(t *testing.T, session, method string, params, result any) {
	t.Helper()
	text, err := b.call(session, method, params)
	if err == nil && result != nil {
		err = json.Unmarshal(text, result)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// page is a tab.
type page struct {
	t       *testing.T
	b       *browser
	target  string
	session string

	exceptions []string // that no script caught
}

func (p profile) open(t *testing.T, url string) *page {
	t.Helper()
	var target struct{ TargetID string }
	p.b.must(t, "", "Target.createTarget", map[string]any{"url": "about:blank", "browserContextId": p.id, "newWindow": true}, &target)
	var attached struct{ SessionID string }
	p.b.must(t, "", "Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &attached)
	tab := &page{t: t, b: p.b, target: target.TargetID, session: attached.SessionID}
	p.b.mu.Lock()
	p.b.pages[tab.session] = tab
	p.b.mu.Unlock()
	t.Cleanup(func() {
		p.b.mu.Lock()
		defer p.b.mu.Unlock()
		for _, e := range tab.exceptions {
			t.Errorf("an exception on %s: %s", url, e)
		}
		delete(p.b.pages, tab.session)
	})
	p.b.must(t, tab.session, "Runtime.enable", nil, nil)
	// Chrome does not finish the transitions of a page behind another one.
	p.b.must(t, tab.session, "Emulation.setFocusEmulationEnabled", map[string]any{"enabled": true}, nil)
	p.b.must(t, tab.session, "Page.navigate", map[string]any{"url": url}, nil)
	tab.wait("the page", `document.readyState === "complete" && location.href !== "about:blank"`)
	return tab
}

func (p *page) reload() {
	p.t.Helper()
	p.do(`window.old = true`)
	p.b.must(p.t, p.session, "Page.reload", nil, nil)
	p.wait("the page again", `!window.old && document.readyState === "complete"`)
}

// close closes the tab, as the user does it.
func (p *page) close() {
	p.t.Helper()
	p.b.must(p.t, "", "Target.closeTarget", map[string]any{"targetId": p.target}, nil)
}

// eval returns the value of a JavaScript expression, awaited when it is a promise.
func (p *page) eval(expression string) (json.RawMessage, error) {
	text, err := p.b.call(p.session, "Runtime.evaluate",
		map[string]any{"expression": expression, "returnByValue": true, "awaitPromise": true, "userGesture": true})
	if err != nil {
		return nil, err
	}
	var r struct {
		Result           struct{ Value json.RawMessage }
		ExceptionDetails *struct{ Exception struct{ Description string } }
	}
	if err := json.Unmarshal(text, &r); err != nil {
		return nil, err
	}
	if r.ExceptionDetails != nil {
		return nil, fmt.Errorf("%s: %s", expression, r.ExceptionDetails.Exception.Description)
	}
	return r.Result.Value, nil
}

// do evaluates a script that must not throw.
func (p *page) do(script string) {
	p.t.Helper()
	if _, err := p.eval(script); err != nil {
		p.t.Fatal(err)
	}
}

// read stores the value of an expression in v.
func (p *page) read(expression string, v any) {
	p.t.Helper()
	text, err := p.eval(expression)
	if err == nil {
		err = json.Unmarshal(text, v)
	}
	if err != nil {
		p.t.Fatalf("%s: %v", expression, err)
	}
}

func (p *page) text(expression string) (s string) { p.t.Helper(); p.read(expression, &s); return s }

// wait waits until the condition is true. A page that is loading may throw.
func (p *page) wait(what, condition string) {
	p.t.Helper()
	var got json.RawMessage
	var err error
	for end := time.Now().Add(deadline); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if got, err = p.eval(condition); err == nil && string(got) == "true" {
			return
		}
	}
	p.shot("failed")
	body, _ := p.eval(`document.body.innerText`)
	p.t.Fatalf("never: %s (%s: %s %v), the page is %s", what, condition, got, err, body)
}

// shotsVariable names the directory for pictures of the pages.
const shotsVariable = "ADMIN_BROWSER_SHOTS"

// shot saves a picture of the page if shotsVariable is set.
func (p *page) shot(name string) {
	p.t.Helper()
	dir := os.Getenv(shotsVariable)
	if dir == "" {
		return
	}
	time.Sleep(time.Second) // the animations of the UI
	var r struct{ Data string }
	p.b.must(p.t, p.session, "Page.captureScreenshot", map[string]any{"format": "png"}, &r)
	png, err := base64.StdEncoding.DecodeString(r.Data)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, strings.ReplaceAll(p.t.Name(), "/", "-")+"-"+name+".png"), png, 0o600)
	}
	if err != nil {
		p.t.Error(err)
	}
}

// js returns v as a JavaScript literal.
func js(v any) string {
	text, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(text)
}
