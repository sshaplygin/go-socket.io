package admin

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// testRedactor returns the redactor of cfg on a server with the options srv.
func testRedactor(t *testing.T, cfg Options, srv socketio.Options) redactor {
	t.Helper()
	srv, err := srv.Normalize()
	if err != nil {
		t.Fatal(err)
	}
	cfg.DisableAuth = true
	if cfg, err = cfg.normalize(srv); err != nil {
		t.Fatal(err)
	}
	return newRedactor(cfg, srv)
}

// received returns the argument i of the first event called name in a step of development.json,
// with the attachments of the event.
func received(t *testing.T, step, name string, i int) (json.RawMessage, [][]byte) {
	t.Helper()
	for _, s := range loadFixture(t, "development").Steps {
		if s.Step != step {
			continue
		}
		for _, p := range s.Received {
			var args []json.RawMessage
			if err := json.Unmarshal(p.Data, &args); err == nil && string(args[0]) == `"`+name+`"` {
				return args[i], p.Attachments
			}
		}
	}
	t.Fatalf("no %s in the step %q", name, step)
	return nil, nil
}

func object(t *testing.T, text json.RawMessage) map[string]any {
	t.Helper()
	var o map[string]any
	if err := json.Unmarshal(text, &o); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return o
}

// TestSocketRecord connects as the client of the fixture does and compares the record of its
// socket with that of the fixture.
func TestSocketRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, _ := start(t, socketio.Options{}, Options{DisableAuth: true})
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		web := serve(t, srv).connectWith(t, "?room=a%2Cb&user=web&token=secret", http.Header{
			"Authorization": {"Bearer secret"}, "Cookie": {"session=secret"}, "X-Forwarded-For": {"203.0.113.7"},
		})
		web.send(`0{"token":"secret"}`)
		ids, err := root.Sockets(bg)
		if err != nil || len(ids) != 1 {
			t.Fatal(ids, err)
		}
		s, ok := root.LocalSockets().Snapshot(ids[0])
		if !ok {
			t.Fatal("no socket")
		}
		sid := "the ID of the session"
		record := testRedactor(t, Options{}, socketio.Options{}).socket(socketio.SocketInfo{SID: sid, SocketID: string(s.ID), Namespace: "/"}, s, "websocket").encode()
		if strings.Contains(string(record), "secret") || strings.Contains(string(record), sid) {
			t.Errorf("a credential is in %s", record)
		}
		got := object(t, record)
		fixed, _ := received(t, "a WebSocket client connects", "socket_connected", 1)
		want := object(t, fixed)
		g, w := got["handshake"].(map[string]any), want["handshake"].(map[string]any)
		for _, pair := range [][2]map[string]any{{got, want}, {g, w}} {
			if a, b := slices.Sorted(maps.Keys(pair[0])), slices.Sorted(maps.Keys(pair[1])); !slices.Equal(a, b) {
				t.Errorf("members %v, want %v", a, b)
			}
			for name, value := range pair[1] {
				if a, b := reflect.TypeOf(pair[0][name]), reflect.TypeOf(value); a != b {
					t.Errorf("%s is a %v, want a %v", name, a, b)
				}
			}
		}
		for _, name := range []string{"transport", "nsp", "data"} {
			if !reflect.DeepEqual(got[name], want[name]) {
				t.Errorf("%s %v, want %v", name, got[name], want[name])
			}
		}
		for _, name := range []string{"address", "secure", "xdomain"} {
			if g[name] != w[name] {
				t.Errorf("handshake.%s %v, want %v", name, g[name], w[name])
			}
		}
		if got["id"] != string(ids[0]) || !reflect.DeepEqual(got["rooms"], []any{string(ids[0])}) {
			t.Errorf("id %v, rooms %v", got["id"], got["rooms"])
		}
		if id := got["clientId"].(string); len(id) != 12 || id != clientID(sid) || id == clientID("another") {
			t.Errorf("clientId %q", id)
		}

		headers, query := g["headers"].(map[string]any), g["query"].(map[string]any)
		for name, value := range map[string]any{
			"authorization": nil, "cookie": nil, "x-forwarded-for": "203.0.113.7", "sec-websocket-key": redacted,
		} {
			if headers[name] != value {
				t.Errorf("header %s %v, want %v", name, headers[name], value)
			}
		}
		for name, value := range map[string]any{"room": "a,b", "user": "web", "token": redacted, "transport": "websocket"} {
			if query[name] != value {
				t.Errorf("query %s %v, want %v", name, query[name], value)
			}
		}
		u, err := url.Parse(g["url"].(string))
		if err != nil {
			t.Fatal(err)
		}
		if u.Path != "/socket.io/" || u.Query().Get("token") != redacted || u.Query().Get("room") != "a,b" || !strings.Contains(u.RawQuery, "token=%5Bredacted%5D") {
			t.Errorf("url %s", u)
		}
	})
}

func TestRedactNames(t *testing.T) {
	const handshake = `{"headers":{"host":"h","token":"1","set-cookie":["a=2","b=3"],"x-forwarded-for":"9.9.9.9","x-own":"4"},` +
		`"address":"127.0.0.1","issued":5,"secure":true,"time":"now","xdomain":true,"auth":{"token":"6"},` +
		`"url":"/socket.io/?Token=7&x-own=8&flag","query":{"Token":"7","x-own":"8","flag":""}}`
	for _, c := range []struct {
		name                         string
		names                        []string
		token, cookie, own, address  string
		queryToken, queryOwn, target string
	}{
		{"default", nil, `"[redacted]"`, `"[redacted]"`, `"4"`, "9.9.9.9", `"[redacted]"`, `"8"`, "/socket.io/?Token=%5Bredacted%5D&x-own=8&flag"},
		{"none", []string{}, `"1"`, `["a=2","b=3"]`, `"4"`, "9.9.9.9", `"7"`, `"8"`, "/socket.io/?Token=7&x-own=8&flag"},
		{"own", []string{"X-Own", "flag"}, `"1"`, `["a=2","b=3"]`, `"[redacted]"`, "9.9.9.9", `"7"`, `"[redacted]"`, "/socket.io/?Token=7&x-own=%5Bredacted%5D&flag"},
		{"address", []string{"X-Forwarded-For"}, `"1"`, `["a=2","b=3"]`, `"4"`, redacted, `"7"`, `"8"`, "/socket.io/?Token=7&x-own=8&flag"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := testRedactor(t, Options{RedactNames: c.names}, socketio.Options{}).handshake(json.RawMessage(handshake))
			got := []string{
				string(h.Headers["token"]), string(h.Headers["set-cookie"]), string(h.Headers["x-own"]), h.Address,
				string(h.Query["Token"]), string(h.Query["x-own"]), h.URL,
			}
			equal(t, got, []string{c.token, c.cookie, c.own, c.address, c.queryToken, c.queryOwn, c.target})
			if string(h.Headers["host"]) != `"h"` || h.Issued != 5 || !h.Secure || h.Time != "now" || !h.XDomain {
				t.Errorf("handshake %+v", h)
			}
		})
	}

	r := testRedactor(t, Options{}, socketio.Options{})
	for text, want := range map[string]string{
		"/x":                        "/x",
		"/x?":                       "/x?",
		"/x?a=1&token=&b=2":         "/x?a=1&token=%5Bredacted%5D&b=2",
		"/x?%74oken=1&TOKEN=2=3":    "/x?%74oken=%5Bredacted%5D&TOKEN=%5Bredacted%5D",
		"/x?token=1&token=2":        "/x?token=%5Bredacted%5D&token=%5Bredacted%5D",
		"/x?tok%zzen=1&b=%zz&&c":    "/x?tok%zzen=%5Bredacted%5D&b=%zz&&c",
		"/token=1?mytoken=1&token2": "/token=1?mytoken=1&token2",
	} {
		if got := r.url(text); got != want {
			t.Errorf("url(%q) = %q, want %q", text, got, want)
		}
	}
	if !r.hides("SESSION") || !r.hides("\u017fession") || r.hides("sessions") || r.hides("") {
		t.Error("the names are compared in another way than without case")
	}

	// The address without and with the headers of a proxy.
	for headers, want := range map[string]string{
		`{}`: "1.1.1.1", `null`: "1.1.1.1",
		`{"cf-connecting-ip":"","x-forwarded-for":"2.2.2.2, 3.3.3.3"}`:      "2.2.2.2, 3.3.3.3",
		`{"cf-connecting-ip":"4.4.4.4","x-forwarded-for":"2.2.2.2"}`:        "4.4.4.4",
		`{"cf-connecting-ip":["4.4.4.4"],"x-forwarded-for":null,"token":1}`: "1.1.1.1",
	} {
		if h := r.handshake(json.RawMessage(`{"address":"1.1.1.1","headers":` + headers + `}`)); h.Address != want {
			t.Errorf("%s: address %s, want %s", headers, h.Address, want)
		}
	}
	for _, raw := range []string{"", "null", "[]", `{"headers":1}`} {
		if got := string(r.socket(socketio.SocketInfo{}, socketio.RemoteSocket{Handshake: json.RawMessage(raw)}, "").encode()); !strings.Contains(got,
			`"data":{},"handshake":{"address":"","headers":{},"query":{},"issued":0,"secure":false,"time":"","url":"","xdomain":false},"rooms":[]`) {
			t.Errorf("handshake %q: %s", raw, got)
		}
	}

	names := DefaultRedactNames()
	names[0] = "changed"
	if DefaultRedactNames()[0] == "changed" {
		t.Error("DefaultRedactNames returns shared memory")
	}
	if names[0] = r.names[0]; !slices.Equal(names, r.names) || len(names) != 18 {
		t.Errorf("names %v", r.names)
	}
}

// nested returns levels arrays, one in the other.
func nested(levels int) json.RawMessage {
	return json.RawMessage(strings.Repeat("[", levels) + strings.Repeat("]", levels))
}

// sendable reports whether the server can send the event.
func sendable(name string, args parser.Arguments) error {
	p, err := parser.EventPacket("/admin", nil, name, args)
	if err == nil {
		_, _, err = parser.Encode(p, parser.Limits{})
	}
	return err
}

func TestRedactData(t *testing.T) {
	r := testRedactor(t, Options{}, socketio.Options{})
	for _, c := range []struct{ data, want string }{
		{"", "{}"},
		{`{"a":1}`, `{"a":1}`},
		{`null`, `null`},
		{`"text"`, `"text"`},
		{`{"_placeholder":true,"num":0}`, "{}"}, // the client of the UI would wait for an attachment
		{string(nested(61)), string(nested(61))},
		{string(nested(62)), "{}"},
		{"{\"a\":\"\xff\"}", "{}"}, // encoding/json takes it, the protocol does not
	} {
		got := r.socketData("/", json.RawMessage(c.data))
		if string(got) != c.want {
			t.Errorf("%s: %s, want %s", c.data, got, c.want)
		}
		if err := sendable("all_sockets", parser.Arguments{Values: []json.RawMessage{fmt.Appendf(nil, `[{"data":%s}]`, got)}}); err != nil {
			t.Errorf("%s: %v", c.data, err)
		}
	}

	var calls []string
	result := json.RawMessage(`{"shown":1}`)
	r = testRedactor(t, Options{RedactData: func(namespace string, data json.RawMessage) json.RawMessage {
		calls = append(calls, namespace+" "+string(data))
		return result
	}}, socketio.Options{})
	if got := r.socketData("/chat", json.RawMessage(`{"a":1}`)); string(got) != `{"shown":1}` {
		t.Errorf("got %s", got)
	}
	r.socketData("/chat", nil) // there is nothing to redact
	equal(t, calls, []string{`/chat {"a":1}`})
	for _, bad := range []string{"", "{", "a", `{} {}`, "\"\xff\""} {
		result = json.RawMessage(bad)
		if got := r.socketData("/", json.RawMessage(`{"a":1}`)); string(got) != "{}" {
			t.Errorf("RedactData returned %q: %s", bad, got)
		}
	}
}

// TestReducedRecord has a record that becomes too large by one member after the other.
func TestReducedRecord(t *testing.T) {
	large := strings.Repeat("x", 1000)
	record := socketRecord{
		ID: "id", ClientID: "client", Transport: "polling", Namespace: "/", Data: json.RawMessage(`{"user":"alice"}`),
		Handshake: handshakeRecord{
			Address: "1.1.1.1", Headers: map[string]json.RawMessage{"a": quote(large)}, Query: map[string]json.RawMessage{"b": quote("c")},
			Issued: 1, Secure: true, Time: "now", URL: "/socket.io/?b=c", XDomain: true,
		},
		Rooms: []socketio.Room{"id", "red"},
	}
	full := string(record.encode())
	reduced := func(data, address, rooms string) string {
		return `{"id":"id","clientId":"client","transport":"polling","nsp":"/","data":` + data + `,"handshake":{"address":"` + address +
			`","headers":{},"query":{},"issued":1,"secure":true,"time":"now","url":"","xdomain":true},"rooms":` + rooms + `}`
	}
	other, own := reduced(`{}`, "1.1.1.1", `["id","red"]`), reduced(`{"user":"alice"}`, "1.1.1.1", `["id","red"]`)
	least := reduced(`{"user":"alice"}`, "", `["id"]`)
	for _, c := range []struct {
		limit int
		own   bool
		want  string // "" for none
	}{
		{len(full), false, full},
		{len(full), true, full},
		{len(full) - 1, false, other},
		{len(other), false, other},
		{len(other) - 1, false, ""},
		{len(full) - 1, true, own},
		{len(own), true, own},
		{len(own) - 1, true, least},
		{0, true, least},
	} {
		got, ok := record.fit(c.limit, c.own)
		if ok && string(got) != c.want || ok != (c.want != "") {
			t.Errorf("fit(%d, %v) = %s, %v; want %s", c.limit, c.own, got, ok, c.want)
		}
	}
	if string(record.encode()) != full {
		t.Error("fit changed the record")
	}
}

// TestEventArguments compares the arguments of events with those of the fixture.
func TestEventArguments(t *testing.T) {
	at := time.Date(2026, 1, 1, 1, 0, 18, 999999, time.FixedZone("", 3600))
	info := socketio.SocketInfo{SID: "session", SocketID: "sio-web-------------", Namespace: "/"}
	r := testRedactor(t, Options{}, socketio.Options{})
	for _, c := range []struct{ step, name string }{
		{"the client emits", "event_received"},
		{"the client emits without arguments", "event_received"},
		{"the client emits binary arguments", "event_received"},
		{"the server emits", "event_sent"},
		{"the server emits binary arguments", "event_sent"},
	} {
		args, attachments := received(t, c.step, c.name, 3)
		packet := parser.Packet{Type: parser.Event, Namespace: "/", Data: args, Attachments: attachments}
		copied := copyEvent(packet, 1000)
		if n := copied.size(); n != payloadSize(attachments, args) {
			t.Errorf("%s: size %d", c.step, n)
		}
		for _, b := range append(attachments, args) { // the server uses its memory again
			clear(b)
		}
		got := r.event(info, copied, at)
		args, attachments = received(t, c.step, c.name, 3)
		if !reflect.DeepEqual(got.Attachments, attachments) {
			t.Errorf("%s: attachments %v, want %v", c.step, got.Attachments, attachments)
		}
		var a, b any
		if err := errors.Join(json.Unmarshal(got.Values[2], &a), json.Unmarshal(args, &b)); err != nil || !reflect.DeepEqual(a, b) {
			t.Errorf("%s: %s, want %s (%v)", c.step, got.Values[2], args, err)
		}
		if len(got.Values) != 4 || string(got.Values[0]) != `"/"` || string(got.Values[1]) != `"sio-web-------------"` || string(got.Values[3]) != `"2026-01-01T00:00:18.000Z"` {
			t.Errorf("%s: %s", c.step, got.Values)
		}
		if err := sendable(c.name, got); err != nil {
			t.Errorf("%s: %v", c.step, err)
		}
	}

	// Attachments without a reference are left out, and the others numbered from 0.
	got := r.event(info, copyEvent(parser.Packet{Type: parser.Event, Data: json.RawMessage(
		`[7,{"_placeholder":true,"num":2},{"_placeholder":true,"num":1},{"_placeholder":true,"num":2}]`,
	), Attachments: [][]byte{{0}, {1}, {2}}}, 1000), at)
	if !reflect.DeepEqual(got.Attachments, [][]byte{{1}, {2}}) ||
		string(got.Values[2]) != `[7,{"_placeholder":true,"num":1},{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]` {
		t.Errorf("%s with %v", got.Values[2], got.Attachments)
	}
}

func TestOmission(t *testing.T) {
	info := socketio.SocketInfo{SocketID: "id", Namespace: "/chat"}
	event := func(r redactor, limit int, data string, attachments ...[]byte) string {
		t.Helper()
		args := r.event(info, copyEvent(parser.Packet{Type: parser.Event, Data: json.RawMessage(data), Attachments: attachments}, limit), time.Now())
		if err := sendable("event_sent", args); err != nil {
			t.Errorf("%s: %v", data, err)
		}
		if strings.Contains(string(args.Values[2]), "[omitted") && args.Attachments != nil {
			t.Errorf("%s: attachments without arguments", data)
		}
		return string(args.Values[2])
	}
	r := testRedactor(t, Options{}, socketio.Options{})
	const binary = `["a",{"_placeholder":true,"num":0}]` // 34 bytes
	for _, c := range []struct {
		name, data  string
		limit       int
		attachments [][]byte
		want        string
	}{
		{"at the limit", `["a","1234"]`, 12, nil, `["a","1234"]`},
		{"above the limit", `["a","1234"]`, 11, nil, `["a","[omitted: 12 bytes]"]`},
		{"attachment at the limit", binary, len(binary) + 3, [][]byte{{1, 2, 3}}, binary},
		{"attachment above the limit", binary, len(binary) + 2, [][]byte{{1, 2, 3}}, fmt.Sprintf(`["a","[omitted: %d bytes]"]`, len(binary)+3)},
		{"name as a number", `[12,3]`, 5, nil, `[12,"[omitted: 6 bytes]"]`},
		{"long name", `["` + strings.Repeat("é", 200) + `"]`, 300, nil, `["` + strings.Repeat("é", 128) + `","[omitted: 404 bytes]"]`},
		{"long name of its own", `["` + strings.Repeat("n", 300) + `"]`, 1000, nil, `["` + strings.Repeat("n", 300) + `"]`},
		{"as deep as the admin event can hold", `["a",` + string(nested(62)) + `]`, 1000, nil, `["a",` + string(nested(62)) + `]`},
		{"deeper", `["a",` + string(nested(63)) + `]`, 1000, nil, `["a","[omitted: 129 bytes]"]`},
	} {
		if got := event(r, c.limit, c.data, c.attachments...); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
	if n := copyEvent(parser.Packet{Data: json.RawMessage(`["a","1234"]`)}, 1).size(); n != len(`"a"`) {
		t.Errorf("an omitted event has %d bytes", n)
	}

	// More attachments than the default of the parser, on a server that takes them.
	data, many := `["a"`, make([][]byte, 0, 100)
	for i := range 100 {
		data += "," + string(parser.Placeholder(i))
		many = append(many, []byte{byte(i)})
	}
	hundred := testRedactor(t, Options{}, socketio.Options{MaxAttachments: 100})
	if got := hundred.event(info, copyEvent(parser.Packet{Type: parser.Event, Data: json.RawMessage(data + "]"), Attachments: many}, 10000), time.Now()); len(got.Attachments) != 100 {
		t.Errorf("%d attachments, want 100", len(got.Attachments))
	}

	var calls []string
	var change func(parser.Arguments) parser.Arguments
	r = testRedactor(t, Options{MaxPayloadBytes: 50, RedactArguments: func(namespace, event string, args parser.Arguments) parser.Arguments {
		calls = append(calls, fmt.Sprintf("%s %s %s %v", namespace, event, args.Values, args.Attachments))
		return change(args)
	}}, socketio.Options{})
	for _, c := range []struct {
		name   string
		change func(parser.Arguments) parser.Arguments
		want   string
	}{
		{"unchanged", func(a parser.Arguments) parser.Arguments { return a }, binary},
		{"none", func(parser.Arguments) parser.Arguments { return parser.Arguments{} }, `["a"]`},
		{"replaced", func(a parser.Arguments) parser.Arguments { a.Values[0] = json.RawMessage(`"hidden"`); return a }, `["a","hidden"]`},
		{"too large", func(a parser.Arguments) parser.Arguments { a.Values[0] = quote(strings.Repeat("x", 48)); return a }, `["a","[omitted: 54 bytes]"]`},
		{"no JSON", func(a parser.Arguments) parser.Arguments { a.Values[0] = json.RawMessage(`1],[2`); return a }, `["a","[omitted: 9 bytes]"]`},
		{"no UTF-8", func(a parser.Arguments) parser.Arguments { a.Values[0] = json.RawMessage("\"\xff\""); return a }, `["a","[omitted: 7 bytes]"]`},
		{"no UTF-8 after the first", func(a parser.Arguments) parser.Arguments {
			a.Values = append(a.Values, json.RawMessage("\"\xff\""))
			return a
		}, `["a","[omitted: 36 bytes]"]`},
		{"missing attachment", func(a parser.Arguments) parser.Arguments { a.Attachments = nil; return a }, `["a","[omitted: 32 bytes]"]`},
	} {
		change = c.change
		if got := event(r, 50, binary, []byte{1}); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
	if want := `/chat a [{"_placeholder":true,"num":0}] [[1]]`; len(calls) != 8 || slices.ContainsFunc(calls, func(c string) bool { return c != want }) {
		t.Errorf("RedactArguments got %q, want 8 times %q", calls, want)
	}
	// The name is cut also when the arguments are omitted after the copy.
	change = func(parser.Arguments) parser.Arguments {
		return parser.Arguments{Values: []json.RawMessage{json.RawMessage("{")}}
	}
	long := testRedactor(t, Options{RedactArguments: func(_, _ string, args parser.Arguments) parser.Arguments { return change(args) }}, socketio.Options{})
	if got, want := event(long, 1000, `["`+strings.Repeat("n", 300)+`",1]`), `["`+strings.Repeat("n", 256)+`","[omitted: 303 bytes]"]`; got != want {
		t.Errorf("a long name after RedactArguments: %s, want %s", got, want)
	}
	if got := event(r, 10, binary, []byte{1}); len(calls) != 8 || !strings.Contains(got, "[omitted") {
		t.Errorf("RedactArguments was called for omitted arguments: %s", got)
	}
}
