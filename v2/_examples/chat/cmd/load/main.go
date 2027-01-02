// Command load puts a load on the chat: clients in rooms of equal size that send messages at a fixed rate,
// whether the earlier ones are acknowledged or not. It reports the time to the acknowledgements, the
// messages that did not arrive and, from the metrics of the server, its queue and its memory.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
)

// dials is how many clients connect at the same time.
const dials = 16

type config struct {
	addr     string
	clients  int
	roomSize int
	rate     float64 // messages a second of one client
	size     int     // characters of a message
	duration time.Duration
	settle   time.Duration // how long to wait for messages that have not arrived after the last answer
	metrics  time.Duration // how long to wait for the metrics of the server, each time
}

func main() {
	var c config
	flag.StringVar(&c.addr, "addr", "http://127.0.0.1:8090", "address of the server")
	flag.IntVar(&c.clients, "clients", 500, "number of clients")
	flag.IntVar(&c.roomSize, "room-size", 10, "clients in a room; each message goes to the others in it")
	flag.Float64Var(&c.rate, "rate", 10, "messages a second of each client")
	flag.IntVar(&c.size, "size", 64, "characters of a message")
	flag.DurationVar(&c.duration, "duration", 30*time.Second, "time in which messages are sent")
	flag.Parse()
	c.settle, c.metrics = 10*time.Second, 5*time.Second
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r, err := run(ctx, c)
	if err == nil {
		r.print(os.Stdout)
	} else if ctx.Err() == nil { // a signal while the clients connect is no failure
		panic(err)
	}
}

// result is the report of a run.
type result struct {
	config
	elapsed             time.Duration // from the first message to the last answer
	sent, answered      int
	delivered, expected int64           // messages at the other clients of the rooms
	inFlight            int64           // the most messages at a time that waited for their answer
	latencies           []time.Duration // from the time at which a message was due to its answer, sorted
	failures            map[string]int
	server              *peaks // nil when the server has no metrics
}

// peaks are the values of the server, scraped each second.
type peaks struct {
	overflows, queued, heap, rss, procs float64
}

// run connects the clients, sends the messages and waits for their answers. The end of ctx ends the
// sending.
func run(ctx context.Context, c config) (*result, error) {
	if c.clients < 1 || c.roomSize < 1 || c.roomSize > event.MaxMembers || c.rate <= 0 || c.size < 1 || c.size > event.MaxText || c.duration <= 0 {
		return nil, fmt.Errorf("a flag is out of its range: %+v", c)
	}
	l := &load{result: result{config: c, failures: map[string]int{}}}
	defer func() {
		for _, cl := range l.clients {
			_ = cl.Close()
		}
	}()
	if err := l.connect(ctx); err != nil {
		return nil, err
	}

	// The metrics are of the whole process, so they are those of the run only when nobody else uses it.
	first, err := c.scrape(ctx)
	if err == nil {
		l.server = &peaks{}
		l.server.add(first, first)
	}
	watched := make(chan struct{})
	watching, unwatch := context.WithCancel(context.WithoutCancel(ctx))
	defer unwatch()
	go func() {
		defer close(watched)
		if l.server != nil {
			l.server.watch(watching, c, first)
		}
	}()

	l.send(ctx)
	// The server queues a message for the others before it answers, so most have arrived.
	for end := time.Now().Add(c.settle); l.arrived.Load() < l.expected && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	unwatch()
	<-watched
	if l.server != nil {
		if last, err := c.scrape(context.WithoutCancel(ctx)); err == nil {
			l.server.add(first, last)
		} else {
			l.failed(err)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.delivered, l.inFlight = l.arrived.Load(), l.peak.Load()
	slices.Sort(l.latencies)
	r := l.result
	r.failures = maps.Clone(r.failures) // a callback of a client can add to l.failures until the client is closed
	return &r, nil
}

type load struct {
	clients []*client.Client

	waiting, peak, arrived atomic.Int64

	mu sync.Mutex // guards the result while messages are sent
	result
}

func (l *load) failed(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures[err.Error()]++
}

func room(client, size int) string { return "load-" + strconv.Itoa(client/size) }

// connect connects the clients and puts them into their rooms.
func (l *load) connect(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	slots := make(chan struct{}, dials)
	var connecting sync.WaitGroup
	for i := range l.config.clients {
		cl, err := l.client(i)
		if err != nil {
			cancel(err)
			break
		}
		l.clients = append(l.clients, cl)
		connecting.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			if err := cl.Connect(ctx); err != nil {
				cancel(fmt.Errorf("client %d: %w", i, err))
			} else if _, err := event.Join.EmitWithAck(ctx, cl, room(i, l.roomSize)); err != nil {
				cancel(fmt.Errorf("client %d: join: %w", i, err))
			}
		})
	}
	connecting.Wait()
	return context.Cause(ctx)
}

func (l *load) client(i int) (*client.Client, error) {
	auth, err := json.Marshal(event.Credentials{Nickname: "load-" + strconv.Itoa(i)})
	if err != nil {
		return nil, err
	}
	// The client opens its session on websocket. One that is lost is a failure of the run.
	cl, err := client.New(strings.TrimSuffix(l.addr, "/")+event.Namespace, client.WithAuth(auth), client.WithReconnection(false))
	if err != nil {
		return nil, err
	}
	cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) {
		if reason != socketio.DisconnectReasonClientDisconnect {
			l.failed(errors.New("disconnected: " + reason))
		}
	})
	cl.OnError(func(_ context.Context, _ *client.Client, err error) { l.failed(err) })
	return cl, errors.Join(
		event.Delivered.HandleClient(cl, func(context.Context, socketio.Endpoint, event.Delivery) error {
			l.arrived.Add(1)
			return nil
		}),
		event.History.HandleClient(cl, func(context.Context, socketio.Endpoint, event.RoomHistory) error { return nil }),
		event.Presence.HandleClient(cl, func(context.Context, socketio.Endpoint, event.RoomPresence) error { return nil }),
	)
}

// send sends the messages and waits for their answers.
func (l *load) send(ctx context.Context) {
	interval := time.Duration(float64(time.Second) / l.rate)
	start := time.Now()
	var sending sync.WaitGroup
	for i, cl := range l.clients {
		post := event.Post{Room: room(i, l.roomSize), Text: strings.Repeat("x", l.size)}
		first := (i / l.roomSize) * l.roomSize
		others := min(l.roomSize, len(l.clients)-first) - 1
		// The clients begin one after another within the first interval.
		phase := interval * time.Duration(i) / time.Duration(len(l.clients))
		sending.Go(func() {
			for due := start.Add(phase); due.Before(start.Add(l.duration)); due = due.Add(interval) {
				select {
				case <-time.After(time.Until(due)):
				case <-ctx.Done():
					return
				}
				sending.Go(func() { l.message(ctx, cl, post, due, others) })
			}
		})
	}
	sending.Wait()
	l.elapsed = time.Since(start)
}

// message sends one message and waits for the answer. The latency counts from the time at which the
// message was due, so that a server that holds up the clients does not hide it.
func (l *load) message(ctx context.Context, cl *client.Client, post event.Post, due time.Time, others int) {
	waiting := l.waiting.Add(1)
	for peak := l.peak.Load(); waiting > peak && !l.peak.CompareAndSwap(peak, waiting); peak = l.peak.Load() {
	}
	_, err := event.Message.EmitWithAck(context.WithoutCancel(ctx), cl, post) // at most AckTimeout
	latency := time.Since(due)
	l.waiting.Add(-1)
	if err != nil {
		l.failed(err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sent++
	if err == nil {
		l.answered++
		l.expected += int64(others)
		l.latencies = append(l.latencies, latency)
	}
}

// percentile returns the value that a part p of the latencies does not exceed.
func (r *result) percentile(p float64) time.Duration {
	if len(r.latencies) == 0 {
		return 0
	}
	return r.latencies[min(int(p*float64(len(r.latencies))), len(r.latencies)-1)].Round(time.Microsecond)
}

func (r *result) print(w io.Writer) {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	line("client: %s %s/%s, GOMAXPROCS %d of %d CPUs", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), runtime.NumCPU())
	line("load: %d clients in rooms of %d, %g messages/s each, %d characters, %s", r.clients, r.roomSize, r.rate, r.size, r.duration)
	line("sent: %d messages in %s (%.0f/s), at most %d at a time without an answer", r.sent, r.elapsed.Round(time.Millisecond), float64(r.sent)/r.elapsed.Seconds(), r.inFlight)
	line("answered: %d, delivered: %d of %d", r.answered, r.delivered, r.expected)
	line("ack latency: p50 %s, p99 %s, max %s", r.percentile(0.5), r.percentile(0.99), r.percentile(1))
	if p := r.server; p == nil {
		line("server: no metrics")
	} else {
		line("server: write buffer overflows %.0f; at most %.0f messages queued for all clients, %.0f MiB heap in use, %.0f MiB resident; GOMAXPROCS %.0f",
			p.overflows, max(p.queued, 0), p.heap/(1<<20), p.rss/(1<<20), p.procs)
	}
	for failure, n := range r.failures {
		line("failed: %d times %q", n, failure) // quoted, because the server can have chosen the text
	}
	_, _ = io.WriteString(w, b.String())
}

// metrics has the sums of the series of a metric, by its name.
type metrics map[string]float64

// series is a line of the text format. The labels are only read where a part of the series counts.
var series = regexp.MustCompile(`(?m)^(\w+)(?:\{(.*)\})? (\S+)$`)

func (c config) scrape(ctx context.Context) (metrics, error) {
	ctx, cancel := context.WithTimeout(ctx, c.metrics)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(c.addr, "/")+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("metrics: " + resp.Status)
	}
	m := metrics{}
	for _, s := range series.FindAllStringSubmatch(string(body), -1) {
		name, labels := s[1], s[2]
		if name == "engineio_packets_total" && (!strings.Contains(labels, `direction="out"`) || !strings.Contains(labels, `type="message"`)) {
			continue
		}
		value, err := strconv.ParseFloat(s[3], 64)
		if err != nil {
			return nil, err
		}
		m[name] += value
	}
	return m, nil
}

func (p *peaks) watch(ctx context.Context, c config, first metrics) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if now, err := c.scrape(ctx); err == nil {
				p.add(first, now)
			}
		case <-ctx.Done():
			return
		}
	}
}

// queued returns the messages that the server has queued and not written: the events and the answers, one
// for each event received. The counters are read one after another, so it is off by a few under load. What a
// session had in its queue when it ended counts to the end.
func (m metrics) queued() float64 {
	return m["socketio_events_sent_total"] + m["socketio_events_received_total"] - m["engineio_packets_total"]
}

func (p *peaks) add(first, now metrics) {
	const overflows = "socketio_write_buffer_overflows_total"
	p.overflows = now[overflows] - first[overflows]
	p.queued = max(p.queued, now.queued()-first.queued()) // next to nothing is queued before the first message
	p.heap = max(p.heap, now["go_memstats_heap_inuse_bytes"])
	p.rss = max(p.rss, now["process_resident_memory_bytes"])
	p.procs = now["go_sched_gomaxprocs_threads"]
}
