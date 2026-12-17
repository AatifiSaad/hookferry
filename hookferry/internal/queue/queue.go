// Package queue carries jobs from PostgreSQL to the workers through a Redis
// stream. Losing Redis loses no work: every job's lease in PostgreSQL runs out
// and the job is queued again.
package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"hookferry/internal/store"
)

const group = "workers"

type Queue struct {
	rdb    *redis.Client
	stream string
}

type Message struct {
	ID  string
	Job store.Job
	// Reclaimed is true when the message was taken over from a worker that
	// stopped responding.
	Reclaimed bool
}

// Open creates the stream and its consumer group if they do not exist yet.
func Open(ctx context.Context, rdb *redis.Client, stream string) (*Queue, error) {
	q := &Queue{rdb: rdb, stream: stream}
	return q, q.ensureGroup(ctx)
}

func (q *Queue) ensureGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, q.stream, group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") { // already exists
		return fmt.Errorf("create consumer group: %w", err)
	}
	return nil
}

// Enqueue adds jobs in one round trip.
func (q *Queue) Enqueue(ctx context.Context, jobs []store.Job) error {
	_, err := q.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, j := range jobs {
			p.XAdd(ctx, &redis.XAddArgs{
				Stream: q.stream,
				Values: []any{"delivery", j.DeliveryID, "attempt", j.Attempt},
			})
		}
		return nil
	})
	return err
}

// Read waits up to block for new messages. It returns nothing on a timeout.
func (q *Queue) Read(ctx context.Context, consumer string, count int, block time.Duration) ([]Message, error) {
	res, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: consumer,
		Streams: []string{q.stream, ">"},
		Count:   int64(count), Block: block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		// Redis restarted without its data, so the group has to be made again.
		if strings.HasPrefix(err.Error(), "NOGROUP") {
			return nil, q.ensureGroup(ctx)
		}
		return nil, err
	}
	return parse(res[0].Messages, false), nil
}

// Reclaim takes over messages that another worker received at least idle ago
// but never acknowledged, which usually means that the worker crashed.
func (q *Queue) Reclaim(ctx context.Context, consumer string, count int, idle time.Duration) ([]Message, error) {
	msgs, _, err := q.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: q.stream, Group: group, Consumer: consumer,
		MinIdle: idle, Start: "0-0", Count: int64(count),
	}).Result()
	if err != nil {
		return nil, err
	}
	return parse(msgs, true), nil
}

// Ack marks a message as finished and deletes it, so the stream stays small.
func (q *Queue) Ack(ctx context.Context, id string) error {
	_, err := q.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, q.stream, group, id)
		p.XDel(ctx, q.stream, id)
		return nil
	})
	return err
}

// Depth counts messages that are waiting or being processed.
func (q *Queue) Depth(ctx context.Context) (int64, error) {
	return q.rdb.XLen(ctx, q.stream).Result()
}

// RemoveConsumer drops this process from the group during a clean shutdown.
// It does nothing if the process still holds messages, because deleting the
// consumer would also delete the record that those messages need recovery.
func (q *Queue) RemoveConsumer(ctx context.Context, consumer string) error {
	held, err := q.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: q.stream, Group: group, Consumer: consumer, Start: "-", End: "+", Count: 1,
	}).Result()
	if err != nil || len(held) > 0 {
		return err
	}
	return q.rdb.XGroupDelConsumer(ctx, q.stream, group, consumer).Err()
}

func parse(in []redis.XMessage, reclaimed bool) []Message {
	out := make([]Message, 0, len(in))
	for _, m := range in {
		id, _ := m.Values["delivery"].(string)
		raw, _ := m.Values["attempt"].(string)
		attempt, _ := strconv.Atoi(raw)
		out = append(out, Message{ID: m.ID, Job: store.Job{DeliveryID: id, Attempt: attempt}, Reclaimed: reclaimed})
	}
	return out
}
