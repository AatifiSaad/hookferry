// Package worker delivers webhooks. Each process runs four kinds of goroutine:
//
//	dispatch  moves due deliveries from PostgreSQL to the Redis stream
//	fetch     reads the stream and hands messages to the senders
//	reclaim   takes over messages from workers that crashed
//	senders   a fixed pool that makes the HTTP requests
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/queue"
	"hookferry/internal/store"
)

type Config struct {
	Name           string        // unique per process
	Concurrency    int           // number of senders
	MaxAttempts    int           // attempts before a delivery is declared dead
	BackoffBase    time.Duration // wait after the first failure
	BackoffMax     time.Duration // longest wait
	RequestTimeout time.Duration // limit for one HTTP request
	ReclaimIdle    time.Duration // silence after which a message is taken over
	Lease          time.Duration // after this, PostgreSQL queues the job again
	PollInterval   time.Duration // how often to look for due deliveries
	BatchSize      int           // deliveries moved to Redis at a time
	MaxQueueDepth  int           // stop dispatching above this
}

func DefaultConfig() Config {
	return Config{
		Concurrency:    50,
		MaxAttempts:    8,
		BackoffBase:    5 * time.Second,
		BackoffMax:     time.Hour,
		RequestTimeout: 10 * time.Second,
		ReclaimIdle:    30 * time.Second,
		Lease:          2 * time.Minute,
		PollInterval:   200 * time.Millisecond,
		BatchSize:      500,
		MaxQueueDepth:  5000,
	}
}

// finishTime is extra time, on top of the request itself, for a sender to save
// the result.
const finishTime = 5 * time.Second

func (c Config) validate() error {
	if c.Concurrency < 1 || c.MaxAttempts < 1 || c.BatchSize < 1 || c.MaxQueueDepth < 1 {
		return errors.New("concurrency, max attempts, batch size, and queue depth must be at least 1")
	}
	if c.BackoffBase <= 0 || c.BackoffMax < c.BackoffBase || c.PollInterval <= 0 {
		return errors.New("backoff and poll interval must be positive, and max backoff at least the base")
	}
	// If these overlapped, a healthy but slow worker would lose its message to
	// another one and the customer would get the webhook twice.
	if c.ReclaimIdle <= c.RequestTimeout+finishTime {
		return fmt.Errorf("reclaim idle (%s) must be longer than the request timeout plus %s", c.ReclaimIdle, finishTime)
	}
	if c.Lease <= c.ReclaimIdle {
		return fmt.Errorf("lease (%s) must be longer than reclaim idle (%s)", c.Lease, c.ReclaimIdle)
	}
	return nil
}

type Worker struct {
	cfg    Config
	store  *store.Store
	queue  *queue.Queue
	slots  *queue.Slots
	logs   logsv1.DeliveryLogsClient
	client *http.Client
}

func New(cfg Config, s *store.Store, q *queue.Queue, slots *queue.Slots, logs logsv1.DeliveryLogsClient, client *http.Client) (*Worker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg, store: s, queue: q, slots: slots, logs: logs, client: client}, nil
}

// Run works until ctx ends. It then stops taking new work, waits for requests
// in progress, and returns.
func (w *Worker) Run(ctx context.Context) {
	// Unbuffered on purpose: a message leaves fetch only when a sender is free.
	work := make(chan queue.Message)

	var producers, senders sync.WaitGroup
	for _, f := range []func(context.Context, chan<- queue.Message){w.fetch, w.reclaim} {
		producers.Add(1)
		go func() {
			defer producers.Done()
			f(ctx, work)
		}()
	}
	producers.Add(2)
	go func() { defer producers.Done(); w.dispatch(ctx) }()
	go func() { defer producers.Done(); w.observe(ctx) }()

	for range w.cfg.Concurrency {
		senders.Add(1)
		go func() {
			defer senders.Done()
			for m := range work {
				// A shutdown must not cut off a request halfway, so this
				// context ignores ctx and has its own time limit.
				mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.RequestTimeout+finishTime)
				w.handle(mctx, m)
				cancel()
			}
		}()
	}

	producers.Wait() // nobody writes to the channel any more
	close(work)      // so it is safe to close, which ends the senders' loops
	senders.Wait()

	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := w.queue.RemoveConsumer(stopCtx, w.cfg.Name); err != nil {
		slog.Warn("could not remove consumer", "error", err)
	}
}

// dispatch moves due deliveries from PostgreSQL to Redis.
func (w *Worker) dispatch(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := w.dispatchOnce(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("dispatch failed", "error", err)
			sleep(ctx, time.Second)
			continue
		}
		// A full batch means there is probably more, so look again at once.
		if n < w.cfg.BatchSize {
			sleep(ctx, w.cfg.PollInterval)
		}
	}
}

func (w *Worker) dispatchOnce(ctx context.Context) (int, error) {
	depth, err := w.queue.Depth(ctx)
	if err != nil {
		return 0, fmt.Errorf("read queue depth: %w", err)
	}
	// Backpressure: when the senders cannot keep up, leave the work safely in
	// PostgreSQL rather than filling the memory of Redis.
	if depth >= int64(w.cfg.MaxQueueDepth) {
		return 0, nil
	}
	jobs, err := w.store.ClaimDue(ctx, w.cfg.BatchSize, w.cfg.Lease)
	if err != nil {
		return 0, fmt.Errorf("claim due deliveries: %w", err)
	}
	if len(jobs) == 0 {
		return 0, nil
	}
	if err := w.queue.Enqueue(ctx, jobs); err != nil {
		// Give the jobs back now. If this fails too, the lease covers it.
		back, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return 0, errors.Join(fmt.Errorf("enqueue: %w", err), w.store.Release(back, jobs))
	}
	return len(jobs), nil
}

func (w *Worker) fetch(ctx context.Context, work chan<- queue.Message) {
	for ctx.Err() == nil {
		msgs, err := w.queue.Read(ctx, w.cfg.Name, w.cfg.Concurrency, time.Second)
		if err != nil && ctx.Err() == nil {
			slog.Error("read from queue failed", "error", err)
			sleep(ctx, time.Second)
			continue
		}
		pass(ctx, work, msgs)
	}
}

func (w *Worker) reclaim(ctx context.Context, work chan<- queue.Message) {
	for ctx.Err() == nil {
		msgs, err := w.queue.Reclaim(ctx, w.cfg.Name, w.cfg.Concurrency, w.cfg.ReclaimIdle)
		if err != nil && ctx.Err() == nil {
			slog.Error("reclaim failed", "error", err)
		}
		if len(msgs) > 0 {
			slog.Info("took over messages from a stopped worker", "count", len(msgs))
			reclaimedTotal.Add(float64(len(msgs)))
			pass(ctx, work, msgs)
			continue
		}
		sleep(ctx, w.cfg.ReclaimIdle/3)
	}
}

// pass hands messages to the senders. Messages left over at shutdown stay
// unacknowledged in Redis, and another worker takes them over.
func pass(ctx context.Context, work chan<- queue.Message, msgs []queue.Message) {
	for _, m := range msgs {
		select {
		case work <- m:
		case <-ctx.Done():
			return
		}
	}
}

// observe updates the gauges that autoscaling and alerts are based on.
func (w *Worker) observe(ctx context.Context) {
	for ctx.Err() == nil {
		if n, err := w.queue.Depth(ctx); err == nil {
			queueDepth.Set(float64(n))
		}
		if d, err := w.store.OldestDue(ctx); err == nil {
			oldestDue.Set(d.Seconds())
		}
		sleep(ctx, 5*time.Second)
	}
}

// handle processes one message. A message is acknowledged only once PostgreSQL
// holds the outcome. If anything fails before that, the message stays in Redis
// and is tried again, which is what makes delivery at-least-once.
func (w *Worker) handle(ctx context.Context, m queue.Message) {
	log := slog.With("delivery_id", m.Job.DeliveryID)

	o, err := w.store.StartAttempt(ctx, m.Job, w.cfg.Lease, m.Reclaimed)
	if errors.Is(err, store.ErrStale) {
		deliveriesTotal.WithLabelValues("duplicate_skipped").Inc()
		w.ack(ctx, m)
		return
	}
	if err != nil {
		log.Error("could not start attempt", "error", err)
		return
	}

	if !o.Active {
		w.finish(ctx, m, o, response{Result: store.Result{Error: "endpoint is disabled"}, permanent: true})
		return
	}

	free, err := w.slots.Take(ctx, o.EndpointID, o.DeliveryID)
	if err != nil {
		log.Warn("could not check the endpoint limit, sending anyway", "error", err)
	} else if !free {
		// Let this sender help someone else instead of waiting for a slot.
		if err := w.store.Postpone(ctx, o, 250*time.Millisecond+rand.N(500*time.Millisecond)); err != nil {
			log.Error("could not postpone", "error", err)
			return
		}
		deliveriesTotal.WithLabelValues("postponed").Inc()
		w.ack(ctx, m)
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, w.cfg.RequestTimeout)
	r := w.send(sendCtx, o)
	cancel()
	requestSeconds.Observe(r.duration.Seconds())
	if err := w.slots.Free(ctx, o.EndpointID, o.DeliveryID); err != nil {
		log.Warn("could not free the endpoint slot", "error", err)
	}
	w.finish(ctx, m, o, r)
}

func (w *Worker) finish(ctx context.Context, m queue.Message, o store.Outgoing, r response) {
	var outcome string
	var err error
	made := o.Attempt + 1 - o.RetryBase
	switch {
	case r.ok():
		outcome = "delivered"
		err = w.store.MarkDelivered(ctx, o, r.Result)
	case r.permanent || made >= w.cfg.MaxAttempts:
		outcome = "dead"
		err = w.store.MarkDead(ctx, o, r.Result)
	default:
		outcome = "retry"
		err = w.store.ScheduleRetry(ctx, o, Backoff(made, w.cfg.BackoffBase, w.cfg.BackoffMax), r.Result)
	}
	if err != nil && !errors.Is(err, store.ErrStale) {
		// Not acknowledged, so the attempt is repeated. The customer may see
		// the webhook twice, but never zero times.
		slog.Error("could not save the result", "delivery_id", o.DeliveryID, "error", err)
		return
	}
	deliveriesTotal.WithLabelValues(outcome).Inc()
	w.ack(ctx, m)
	w.record(ctx, o, r)
}

func (w *Worker) ack(ctx context.Context, m queue.Message) {
	if err := w.queue.Ack(ctx, m.ID); err != nil {
		// Harmless: the message comes back and is skipped as a duplicate.
		slog.Warn("could not acknowledge", "message_id", m.ID, "error", err)
	}
}

// record saves the attempt through the logs service. Logs are useful but not
// essential, so a failure here never affects the delivery.
func (w *Worker) record(ctx context.Context, o store.Outgoing, r response) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := w.logs.RecordAttempt(ctx, &logsv1.RecordAttemptRequest{Attempt: &logsv1.Attempt{
		DeliveryId:      o.DeliveryID,
		EventId:         o.EventID,
		EndpointId:      o.EndpointID,
		AttemptNumber:   int32(o.Attempt + 1),
		Url:             o.URL,
		StatusCode:      int32(r.StatusCode),
		Error:           r.Error,
		ResponseHeaders: r.headers,
		ResponseBody:    r.body,
		DurationMs:      r.duration.Milliseconds(),
		AttemptedAt:     timestamppb.Now(),
	}})
	if err != nil {
		logFailures.Inc()
		slog.Warn("could not record attempt", "delivery_id", o.DeliveryID, "error", err)
	}
}

// sleep waits for d, or less if ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
