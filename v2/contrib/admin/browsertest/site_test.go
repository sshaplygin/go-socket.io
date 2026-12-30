//go:build browsertest

package browsertest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	admin "github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

var bg = context.Background()

const (
	username = "admin"
	password = "changeit"
	modules  = "../testdata/node_modules" // make admin-browser-deps
	uiFiles  = modules + "/@socket.io/admin-ui/ui/dist"
)

var (
	chromium *browser
	uiURL    string // the UI on an origin of its own
)

func TestMain(m *testing.M) {
	if err := run(m); err != nil {
		panic(err)
	}
}

func run(m *testing.M) error {
	if _, err := os.Stat(filepath.Join(uiFiles, "index.html")); err != nil {
		return fmt.Errorf("no Admin UI, run make admin-browser-deps in v2: %w", err)
	}
	ui, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	uiURL = "http://" + ui.Addr().String()
	files := &http.Server{Handler: http.FileServer(http.Dir(uiFiles)), ReadHeaderTimeout: deadline}
	go func() { _ = files.Serve(ui) }()
	defer func() { _ = files.Close() }()

	dir, err := os.MkdirTemp("", "admin-browser-")
	if err != nil {
		return err
	}
	// The processes of the browser can still write for a moment after its end.
	defer func() {
		for range 50 {
			if os.RemoveAll(dir) == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	if chromium, err = launch(dir); err != nil {
		return err
	}
	defer func() { _ = chromium.close() }()
	m.Run() // the binary ends with its result
	return nil
}

// site is a server with the instrumentation, a page for application clients and one address for all
// its restarts.
type site struct {
	t    *testing.T
	addr string
	cfg  admin.Options

	names     []string      // of the transports
	heartbeat time.Duration // PingInterval and PingTimeout, 0 for the defaults

	srv   *socketio.Server
	admin *admin.Admin
	http  *http.Server
	log   *records

	mu         sync.Mutex
	transports map[string]string // by session
	hold       chan struct{}     // upgrades of application clients wait for it
	conns      []net.Conn        // since the start
	served     chan struct{}
}

// listener records the connections of s.
type listener struct {
	net.Listener
	s *site
}

func (l listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.s.mu.Lock()
		l.s.conns = append(l.s.conns, c)
		l.s.mu.Unlock()
	}
	return c, err
}

// drop closes every connection without a word, as a proxy that is restarted. The clients reconnect.
func (s *site) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

type records struct {
	mu    sync.Mutex
	lines []string
}

func (r *records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *records) WithGroup(string) slog.Handler            { return r }

func (r *records) Handle(_ context.Context, rec slog.Record) error {
	line := rec.Message
	rec.Attrs(func(a slog.Attr) bool { line += fmt.Sprintf(" %s=%v", a.Key, a.Value); return true })
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, line)
	return nil
}

func (r *records) has(parts ...string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.lines, func(line string) bool {
		return !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) })
	})
}

// transports are those of a server that accepts the origin of the UI and its own.
func transports(names ...string) []transport.Transport {
	origin := func(r *http.Request) bool {
		o := r.Header.Get("Origin")
		return o == "" || o == uiURL || o == "http://"+r.Host
	}
	var list []transport.Transport
	for _, name := range names {
		if name == "polling" {
			list = append(list, &polling.Transport{CheckOrigin: origin})
		} else {
			list = append(list, &websocket.Transport{CheckOrigin: origin})
		}
	}
	return list
}

func credentials(t *testing.T) admin.AuthFunc {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	f, err := admin.BasicAuth(username, hash)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// newSite starts a server with cfg and the credentials of the tests, for all transports unless
// names has others.
func newSite(t *testing.T, cfg admin.Options, names ...string) *site {
	t.Helper()
	if len(names) == 0 {
		names = []string{"polling", "websocket"}
	}
	cfg.Authenticate = credentials(t)
	s := &site{t: t, addr: "127.0.0.1:0", cfg: cfg, names: names}
	s.start()
	t.Cleanup(s.stop)
	return s
}

func (s *site) url() string { return "http://" + s.addr }

func (s *site) start() {
	s.t.Helper()
	s.log = &records{}
	s.transports = map[string]string{}
	move := func(sid, to string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.transports[sid] = to
	}
	hooks := &engineio.Hooks{
		SessionOpen: func(ctx context.Context, i engineio.SessionInfo) context.Context {
			move(i.SID, i.Transport)
			return ctx
		},
		UpgradeEnd: func(_ context.Context, i engineio.SessionInfo, _, to string, err error) {
			if err == nil {
				move(i.SID, to)
			}
		},
	}
	opts, a, err := admin.Instrument(socketio.Options{Logger: slog.New(s.log), Engine: engineio.Options{
		Transports: transports(s.names...), Hooks: hooks, PingInterval: s.heartbeat, PingTimeout: s.heartbeat,
	}}, s.cfg)
	if err != nil {
		s.t.Fatal(err)
	}
	if s.srv, err = socketio.NewServer(opts); err != nil {
		s.t.Fatal(err)
	}
	s.admin = a
	for _, name := range []string{"/", "/orders"} {
		n, err := s.srv.Namespace(bg, name)
		if err == nil {
			err = serveApplication(n)
		}
		if err != nil {
			s.t.Fatal(err)
		}
	}
	if err := a.Start(bg, s.srv); err != nil {
		s.t.Fatal(err)
	}
	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		s.t.Fatal(err)
	}
	s.addr = l.Addr().String()
	mux := http.NewServeMux()
	mux.HandleFunc("/socket.io/", s.socket)
	mux.HandleFunc("/app", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`<!doctype html><meta charset="utf-8"><title>app</title><script src="/client/socket.io.min.js"></script><p>app`))
	})
	mux.Handle("/client/", http.StripPrefix("/client/", http.FileServer(http.Dir(modules+"/socket.io-client/dist"))))
	s.http = &http.Server{Handler: mux, ReadHeaderTimeout: deadline}
	s.served = make(chan struct{})
	h, served := s.http, s.served
	go func() { defer close(served); _ = h.Serve(listener{l, s}) }()
}

// socket passes a request on. While hold is set the upgrade of a page of the application waits.
func (s *site) socket(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	hold := s.hold
	s.mu.Unlock()
	if q := r.URL.Query(); hold != nil && q.Get("transport") == "websocket" && r.Header.Get("Origin") == s.url() {
		<-hold
	}
	s.srv.ServeHTTP(w, r)
}

// holdUpgrades keeps the application clients on polling until release is called.
func (s *site) holdUpgrades() (release func()) {
	hold := make(chan struct{})
	s.mu.Lock()
	s.hold = hold
	s.mu.Unlock()
	return sync.OnceFunc(func() {
		s.mu.Lock()
		s.hold = nil
		s.mu.Unlock()
		close(hold)
	})
}

// stop shuts the server down in the order of an application.
func (s *site) stop() {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(bg, deadline)
	defer cancel()
	if err := errors.Join(s.srv.Shutdown(ctx), s.admin.Close(), s.http.Shutdown(ctx)); err != nil {
		s.t.Errorf("shutdown: %v", err)
	}
	<-s.served
}

type user struct {
	User string `json:"user"`
}

type said struct {
	Room string `json:"room"`
	Text string `json:"text"`
}

// serveApplication registers what the clients of the tests use.
func serveApplication(n *socketio.Namespace) error {
	posted := socketio.NewEvent[said]("said")
	return errors.Join(
		n.Use(socketio.Auth(func(_ context.Context, s *socketio.Socket, u user) error {
			socketio.SetData(s, u)
			return nil
		})),
		socketio.NewEvent[string]("join").Handle(n, func(_ context.Context, s *socketio.Socket, room string) error {
			return s.Join(socketio.Room(room))
		}),
		socketio.NewEvent[string]("leave").Handle(n, func(_ context.Context, s *socketio.Socket, room string) error {
			return s.Leave(socketio.Room(room))
		}),
		socketio.NewEvent[string]("rename").Handle(n, func(_ context.Context, s *socketio.Socket, name string) error {
			socketio.SetData(s, user{name})
			return nil
		}),
		socketio.NewEvent[socketio.Binary]("file").Handle(n, func(context.Context, *socketio.Socket, socketio.Binary) error {
			return nil
		}),
		socketio.NewEvent[said]("say").Handle(n, func(ctx context.Context, _ *socketio.Socket, m said) error {
			_, err := posted.EmitTo(ctx, n.To(socketio.Room(m.Room)), m)
			return err
		}),
	)
}

// eventually waits for a condition of the server.
func (s *site) eventually(what string, f func() bool) {
	s.t.Helper()
	for end := time.Now().Add(deadline); !f(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			s.t.Fatalf("never: %s", what)
		}
	}
}

// application is a page with clients of the application.
type application struct{ *page }

func (s *site) application(t *testing.T, p profile) application {
	t.Helper()
	return application{p.open(t, s.url()+"/app")}
}

// connect connects the client name to a namespace and returns its socket ID. Two clients of a page
// share the session, unless options has forceNew.
func (a application) connect(name, nsp, options string) string {
	a.t.Helper()
	a.do(fmt.Sprintf(`window[%[1]s] = io(%[2]s, {auth: {user: %[1]s}, ...%[3]s}); 0`, js(name), js(nsp), options))
	a.wait(name+" connected", js(name)+` in window && window[`+js(name)+`].connected`)
	return a.text(`window[` + js(name) + `].id`)
}

// ui is a page of the Admin UI.
type ui struct {
	*page
	site *site
}

func (s *site) ui(t *testing.T, p profile) ui {
	t.Helper()
	return ui{p.open(t, uiURL+"/"), s}
}

const store = `document.getElementById("app").__vue__.$store.state`

// submit fills in the login dialog and sends it.
func (u ui) submit(user, pass string, wsOnly bool) {
	u.t.Helper()
	u.wait("the login dialog", `!!document.querySelector(".v-dialog--active form")`)
	u.do(fmt.Sprintf(`(() => {
		const fields = document.querySelectorAll(".v-dialog--active form input:not([type=checkbox])");
		[%s, %s, %s].forEach((value, i) => { fields[i].value = value; fields[i].dispatchEvent(new Event("input")); });
	})()`, js(u.site.url()), js(user), js(pass)))
	if wsOnly {
		u.do(`document.querySelectorAll(".v-dialog--active form input[type=checkbox]")[0].click()`)
		u.wait("the advanced options", `document.querySelectorAll(".v-dialog--active form input[type=checkbox]").length === 2`)
		u.do(`document.querySelectorAll(".v-dialog--active form input[type=checkbox]")[1].click()`)
	}
	u.wait("a button that can be clicked", `!document.querySelector(".v-dialog--active form button[type=submit]").disabled`)
	u.do(`document.querySelector(".v-dialog--active form button[type=submit]").click()`)
}

func (u ui) login(wsOnly bool) {
	u.t.Helper()
	u.submit(username, password, wsOnly)
	u.connected()
}

// connected waits until the UI has the connection and the first statistics, and no dialog.
func (u ui) connected() {
	u.t.Helper()
	u.wait("a connected UI", store+`.connection.connected && `+store+`.servers.servers.length > 0 && !document.querySelector(".v-dialog--active")`)
}

// refused waits for the text of the login dialog.
func (u ui) refused(text string) {
	u.t.Helper()
	u.wait("the error "+text, `document.querySelector(".v-dialog--active .red--text")?.innerText.trim() === `+js(text))
}

// visit opens a page of the UI by its path.
func (u ui) visit(path string) {
	u.t.Helper()
	u.do(`location.hash = ` + js("#"+path))
	u.wait("the page "+path, `document.querySelectorAll("main .v-breadcrumbs").length === 1 || `+js(path)+` === "/"`)
}

// namespace selects a namespace in the selector of the page.
func (u ui) namespace(name string) {
	u.t.Helper()
	u.do(`document.querySelector("main .v-select__slot").click()`)
	item := `[...document.querySelectorAll(".menuable__content__active .v-list-item")].find((x) => x.innerText.trim() === ` + js(name) + `)`
	u.wait("the namespace "+name, `!!`+item)
	u.do(item + `.click()`)
	u.wait("the selection of "+name, store+`.main.selectedNamespace.name === `+js(name))
}

// row is an expression for the table row that has text, or undefined.
func row(text string) string {
	return `[...document.querySelectorAll("main tbody tr")].find((x) => x.textContent.includes(` + js(text) + `))`
}

// click clicks the button with an icon, in the row that has text if that is not empty.
func (u ui) click(text, icon string) {
	u.t.Helper()
	where := `document.querySelector("main")`
	if text != "" {
		where = row(text)
	}
	button := where + `?.querySelector("button ` + icon + `")?.closest("button")`
	u.wait("the button "+icon+" of "+text, button+`?.disabled === false`)
	u.do(button + `.click()`)
}

// command clicks the button with an icon in the row that has text, on the page of path. The UI takes
// the click also for one on the row and opens the page of that, so path is visited again.
func (u ui) command(path, text, icon string) {
	u.t.Helper()
	u.visit(path)
	u.click(text, icon)
	u.visit(path)
}

// The icons of the commands.
const (
	iconDisconnect = ".mdi-logout"
	iconLeave      = ".mdi-tag-off-outline"
	iconJoin       = ".mdi-tag-plus-outline"
)

// own returns the socket ID of the UI.
func (u ui) own() string {
	u.t.Helper()
	const list = store + `.main.namespaces.find((n) => n.name === "/admin")?.sockets.filter((s) => s.data.adminView)`
	u.wait("the own socket", list+`?.length === 1`)
	return u.text(list + `[0].id`)
}

// state is what the lists of the UI show, or what they have to show, sorted.
type state struct {
	Sockets []string // namespace, ID, transport and data, and the rooms
	Rooms   []string // namespace, name and the IDs of the sockets
	Clients []string // the IDs of the sockets of each
}

const shown = `(() => {
	const main = ` + store + `.main, text = (...list) => JSON.stringify(list), ids = (list) => list.map((s) => s.id).sort();
	return {
		Sockets: main.namespaces.flatMap((n) => n.sockets.map((s) =>
			text(n.name, s.id, s.transport, s.data.adminView ? {} : s.data, [...s.rooms].sort()))).sort(),
		Rooms: main.namespaces.flatMap((n) => n.rooms.map((r) => text(n.name, r.name, ids(r.sockets)))).sort(),
		Clients: main.clients.map((c) => text(...ids(c.sockets))).sort(),
	};
})()`

// state returns the state of the server in the form of shown.
func (s *site) state() (want state) {
	text := func(list ...any) string { return js(list) }
	rooms, clients := map[[2]string][]string{}, map[string][]string{}
	for _, x := range s.srv.Snapshot(1 << 20).Sockets {
		remote := x.Socket.Snapshot()
		if remote.Data == nil {
			remote.Data = json.RawMessage(`{}`)
		}
		var names []string
		for _, r := range x.Rooms {
			names = append(names, string(r))
			key := [2]string{x.Info.Namespace, string(r)}
			rooms[key] = append(rooms[key], x.Info.SocketID)
		}
		slices.Sort(names)
		want.Sockets = append(want.Sockets, text(x.Info.Namespace, x.Info.SocketID, s.transport(x.Info.SID), remote.Data, names))
		clients[x.Info.SID] = append(clients[x.Info.SID], x.Info.SocketID)
	}
	for key, ids := range rooms {
		slices.Sort(ids)
		want.Rooms = append(want.Rooms, text(key[0], key[1], ids))
	}
	for _, ids := range clients {
		slices.Sort(ids)
		var list []any
		for _, id := range ids {
			list = append(list, id)
		}
		want.Clients = append(want.Clients, text(list...))
	}
	slices.Sort(want.Sockets)
	slices.Sort(want.Rooms)
	slices.Sort(want.Clients)
	return want
}

func (s *site) transport(sid string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transports[sid]
}

// settled waits until every session is on a transport.
func (s *site) settled(transport string) {
	s.t.Helper()
	s.eventually("every session on "+transport, func() bool {
		return !slices.ContainsFunc(s.srv.Snapshot(1<<20).Sockets, func(x socketio.SocketSnapshot) bool {
			return s.transport(x.Info.SID) != transport
		})
	})
}

// converges waits until the UI shows the state of the server.
func (u ui) converges() {
	u.t.Helper()
	var got, want state
	for end := time.Now().Add(deadline); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		want = u.site.state()
		u.read(shown, &got)
		if slices.Equal(got.Sockets, want.Sockets) && slices.Equal(got.Rooms, want.Rooms) && slices.Equal(got.Clients, want.Clients) {
			return
		}
	}
	u.shot("failed")
	u.t.Fatalf("the UI shows\n%s\nand the server has\n%s", js(got), js(want))
}
