package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/queue"
	"hookferry/internal/safehttp"
	"hookferry/internal/signing"
	"hookferry/internal/store"
	"hookferry/internal/testenv"
)

var ctx = context.Background()

// fakeLogs stands in for the logs service, so these tests need no MongoDB.
type fakeLogs struct {
	logsv1.DeliveryLogsClient
	mu       sync.Mutex
	attempts []*logsv1.Attempt
}

func (f *fakeLogs) RecordAttempt(_ context.Context, in *logsv1.RecordAttemptRequest, _ ...grpc.CallOption) (*logsv1.RecordAttemptResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, in.Attempt)
	return &logsv1.RecordAttemptResponse{}, nil
}

func (f *fakeLogs) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.attempts)
}

type env struct {
	t     *testing.T
	store *store.Store
	queue *queue.Queue
	slots *queue.Slots
	logs  *fakeLogs
	acc   string
	cfg   Config
}

func setup(t *testing.T) *env {
	t.Helper()
	s := testenv.Store(t)
	rdb := testenv.Redis(t)
	acc, _, err := s.CreateAccount(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Name = "worker-1"
	cfg.Concurrency = 5
	cfg.MaxAttempts = 3
	cfg.BackoffBase = 10 * time.Millisecond
	cfg.PollInterval = 10 * time.Millisecond
	return &env{t: t, store: s, queue: testenv.Queue(t, rdb), logs: &fakeLogs{}, acc: acc.ID, cfg: cfg,
		slots: queue.NewSlots(rdb, 20, time.Minute)}
}

func (e *env) worker(allowPrivate bool) *Worker {
	e.t.Helper()
	w, err := New(e.cfg, e.store, e.queue, e.slots, e.logs, safehttp.NewClient(e.cfg.RequestTimeout, allowPrivate))
	if err != nil {
		e.t.Fatal(err)
	}
	return w
}

// start runs a worker and returns a function that stops it and waits for it.
func (e *env) start(allowPrivate bool) (stop func()) {
	w := e.worker(allowPrivate)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(runCtx); close(done) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	e.t.Cleanup(stop)
	return stop
}

func (e *env) endpoint(h http.HandlerFunc) store.Endpoint {
	e.t.Helper()
	srv := httptest.NewServer(h)
	e.t.Cleanup(srv.Close)
	ep, err := e.store.CreateEndpoint(ctx, e.acc, srv.URL, signing.NewSecret(), []string{})
	if err != nil {
		e.t.Fatal(err)
	}
	return ep
}

func (e *env) event() string {
	e.t.Helper()
	ev, _, err := e.store.CreateEvent(ctx, e.acc, "order.created", json.RawMessage(`{"total":42}`), "")
	if err != nil {
		e.t.Fatal(err)
	}
	return ev.ID
}

// waitFor polls until every delivery of the event has the given status.
func (e *env) waitFor(event, status string) store.Delivery {
	e.t.Helper()
	var ds []store.Delivery
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var err error
		ds, err = e.store.ListDeliveries(ctx, e.acc, store.DeliveryFilter{EventID: event, Limit: 100})
		if err != nil {
			e.t.Fatal(err)
		}
		done := len(ds) > 0
		for _, d := range ds {
			done = done && d.Status == status
		}
		if done {
			return ds[0]
		}
	}
	e.t.Fatalf("deliveries did not become %s: %+v", status, ds)
	return store.Delivery{}
}

func TestDeliversSignedWebhook(t *testing.T) {
	e := setup(t)
	type got struct {
		header http.Header
		body   []byte
	}
	received := make(chan got, 1)
	ep := e.endpoint(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		received <- got{r.Header, b}
		w.Write([]byte("thanks"))
	})
	e.start(true)
	id := e.event()

	if d := e.waitFor(id, store.StatusDelivered); d.Attempts != 1 || d.LastStatusCode == nil || *d.LastStatusCode != 200 {
		t.Errorf("unexpected delivery: %+v", d)
	}
	g := <-received
	if err := signing.Verify(ep.Secret, g.header.Get(signing.HeaderID), g.header.Get(signing.HeaderTimestamp),
		g.header.Get(signing.HeaderSignature), g.body, time.Now(), time.Minute); err != nil {
		t.Errorf("signature: %v", err)
	}
	var msg struct {
		ID   string
		Type string
		Data struct{ Total int }
	}
	if err := json.Unmarshal(g.body, &msg); err != nil || msg.ID != id || msg.Type != "order.created" || msg.Data.Total != 42 {
		t.Errorf("unexpected body %s (%v)", g.body, err)
	}
}

func TestRetriesUntilSuccess(t *testing.T) {
	e := setup(t)
	var calls atomic.Int32
	e.endpoint(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	stop := e.start(true)
	if d := e.waitFor(e.event(), store.StatusDelivered); d.Attempts != 3 || d.LastError != nil {
		t.Errorf("unexpected delivery: %+v", d)
	}
	stop() // the last attempt is logged after its result is saved
	if n := e.logs.count(); n != 3 {
		t.Errorf("logged %d attempts, want 3", n)
	}
}

func TestDeadLetterAndManualRetry(t *testing.T) {
	e := setup(t)
	var healthy atomic.Bool
	e.endpoint(func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	e.start(true)
	id := e.event()
	d := e.waitFor(id, store.StatusDead)
	if d.Attempts != 3 {
		t.Errorf("gave up after %d attempts, want 3", d.Attempts)
	}

	// A manual retry gets a full new set of attempts, not just one more.
	if err := e.store.RetryDead(ctx, e.acc, d.ID); err != nil {
		t.Fatal(err)
	}
	if d = e.waitFor(id, store.StatusDead); d.Attempts != 6 {
		t.Errorf("gave up after %d attempts in total, want 6", d.Attempts)
	}

	healthy.Store(true)
	if err := e.store.RetryDead(ctx, e.acc, d.ID); err != nil {
		t.Fatal(err)
	}
	e.waitFor(id, store.StatusDelivered)
}

func TestPrivateAddressIsNeverCalled(t *testing.T) {
	e := setup(t)
	var called atomic.Bool
	e.endpoint(func(http.ResponseWriter, *http.Request) { called.Store(true) })
	e.start(false)
	d := e.waitFor(e.event(), store.StatusDead)
	if d.Attempts != 1 || d.LastError == nil || !strings.Contains(*d.LastError, "not allowed") {
		t.Errorf("unexpected delivery: %+v", d)
	}
	if called.Load() {
		t.Error("the local server was called")
	}
}

// A worker takes a message, starts sending, and dies. Another one must finish.
func TestCrashedWorkerIsReplaced(t *testing.T) {
	e := setup(t)
	var calls atomic.Int32
	e.endpoint(func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	id := e.event()

	w := e.worker(true)
	if _, err := w.dispatchOnce(ctx); err != nil {
		t.Fatal(err)
	}
	msgs, err := e.queue.Read(ctx, "crashed-worker", 10, time.Second)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("msgs=%v err=%v", msgs, err)
	}
	if _, err := e.store.StartAttempt(ctx, msgs[0].Job, time.Minute, false); err != nil {
		t.Fatal(err)
	}
	// The crash happens here: nothing is acknowledged.

	taken, err := e.queue.Reclaim(ctx, e.cfg.Name, 10, 0)
	if err != nil || len(taken) != 1 {
		t.Fatalf("taken=%v err=%v", taken, err)
	}
	w.handle(ctx, taken[0])
	e.waitFor(id, store.StatusDelivered)
	if n := calls.Load(); n != 1 {
		t.Errorf("endpoint was called %d times, want 1", n)
	}
	if n, _ := e.queue.Depth(ctx); n != 0 {
		t.Errorf("%d messages left in the queue", n)
	}
}

// Redis loses the message completely. The lease in PostgreSQL brings it back.
func TestLostMessageIsQueuedAgain(t *testing.T) {
	e := setup(t)
	e.endpoint(func(http.ResponseWriter, *http.Request) {})
	id := e.event()
	if jobs, err := e.store.ClaimDue(ctx, 10, 50*time.Millisecond); err != nil || len(jobs) != 1 {
		t.Fatalf("jobs=%v err=%v", jobs, err)
	}
	// The job never reaches Redis.
	e.start(true)
	e.waitFor(id, store.StatusDelivered)
}

func TestDuplicateMessageIsSkipped(t *testing.T) {
	e := setup(t)
	var calls atomic.Int32
	e.endpoint(func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	id := e.event()
	jobs, err := e.store.ClaimDue(ctx, 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if err := e.queue.Enqueue(ctx, jobs); err != nil {
			t.Fatal(err)
		}
	}
	stop := e.start(true)
	e.waitFor(id, store.StatusDelivered)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if n, _ := e.queue.Depth(ctx); n == 0 {
			break
		}
	}
	stop()
	if n := calls.Load(); n != 1 {
		t.Errorf("endpoint was called %d times, want 1", n)
	}
}

// One endpoint hangs. Its backlog must not hold up another endpoint.
func TestSlowEndpointDoesNotBlockOthers(t *testing.T) {
	e := setup(t) // 5 senders
	e.slots = queue.NewSlots(testenv.Redis(t), 2, time.Minute)

	release := make(chan struct{})
	var open, peak atomic.Int32
	slow := e.endpoint(func(http.ResponseWriter, *http.Request) {
		peak.Store(max(peak.Load(), open.Add(1)))
		<-release
		open.Add(-1)
	})
	for range 20 {
		e.event() // only the slow endpoint exists so far
	}
	fast := e.endpoint(func(http.ResponseWriter, *http.Request) {})
	e.start(true)
	t.Cleanup(func() { close(release) }) // runs before the worker is stopped

	id := e.event() // goes to both endpoints
	deadline := time.Now().Add(5 * time.Second)
	for done := false; !done; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the fast endpoint had to wait for the slow one")
		}
		ds, err := e.store.ListDeliveries(ctx, e.acc, store.DeliveryFilter{EventID: id, Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range ds {
			done = done || (d.EndpointID == fast.ID && d.Status == store.StatusDelivered)
		}
	}
	if p := peak.Load(); p > 2 {
		t.Errorf("endpoint %s had %d open requests, want at most 2", slow.ID, p)
	}
}

func TestShutdownFinishesOpenRequests(t *testing.T) {
	e := setup(t)
	started := make(chan struct{})
	e.endpoint(func(http.ResponseWriter, *http.Request) {
		close(started)
		time.Sleep(300 * time.Millisecond)
	})
	stop := e.start(true)
	id := e.event()
	<-started
	stop() // like SIGTERM while the request is open
	ds, err := e.store.ListDeliveries(ctx, e.acc, store.DeliveryFilter{EventID: id, Limit: 1})
	if err != nil || ds[0].Status != store.StatusDelivered {
		t.Errorf("deliveries=%+v err=%v", ds, err)
	}
}

func TestBackoff(t *testing.T) {
	const base, limit = time.Second, time.Minute
	for n, full := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 10: limit, 500: limit} {
		for range 100 {
			if d := Backoff(n, base, limit); d < full/2 || d > full {
				t.Fatalf("attempt %d: got %s, want between %s and %s", n, d, full/2, full)
			}
		}
	}
}

func TestConfigRejectsOverlappingTimeouts(t *testing.T) {
	c := DefaultConfig()
	if err := c.validate(); err != nil {
		t.Errorf("default config is invalid: %v", err)
	}
	c.RequestTimeout = time.Minute // longer than ReclaimIdle
	if c.validate() == nil {
		t.Error("a request timeout above the reclaim time must be rejected")
	}
}
