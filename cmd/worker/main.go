// Command worker delivers webhooks. Run as many copies as needed.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/config"
	"hookferry/internal/ops"
	"hookferry/internal/queue"
	"hookferry/internal/safehttp"
	"hookferry/internal/store"
	"hookferry/internal/worker"
)

func main() { ops.Main("worker", run) }

func run(ctx context.Context) error {
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	def := worker.DefaultConfig()

	var env config.Loader
	opsAddr := env.String("OPS_ADDR", ":9090")
	dbURL := env.Required("DATABASE_URL")
	dbConns := env.Int("DATABASE_MAX_CONNS", 20)
	redisURL := env.Required("REDIS_URL")
	logsAddr := env.Required("LOGS_ADDR")
	perEndpoint := env.Int("MAX_IN_FLIGHT_PER_ENDPOINT", 20)
	allowPrivate := env.Bool("ALLOW_PRIVATE_TARGETS", false)
	cfg := worker.Config{
		Name:           fmt.Sprintf("%s-%d-%d", host, os.Getpid(), time.Now().UnixNano()),
		Concurrency:    env.Int("CONCURRENCY", def.Concurrency),
		MaxAttempts:    env.Int("MAX_ATTEMPTS", def.MaxAttempts),
		BackoffBase:    env.Duration("BACKOFF_BASE", def.BackoffBase),
		BackoffMax:     env.Duration("BACKOFF_MAX", def.BackoffMax),
		RequestTimeout: env.Duration("REQUEST_TIMEOUT", def.RequestTimeout),
		ReclaimIdle:    env.Duration("RECLAIM_IDLE", def.ReclaimIdle),
		Lease:          env.Duration("LEASE", def.Lease),
		PollInterval:   env.Duration("POLL_INTERVAL", def.PollInterval),
		BatchSize:      env.Int("BATCH_SIZE", def.BatchSize),
		MaxQueueDepth:  env.Int("MAX_QUEUE_DEPTH", def.MaxQueueDepth),
	}
	if err := env.Err(); err != nil {
		return err
	}
	if allowPrivate {
		slog.Warn("private addresses are allowed as targets; never use this in production")
	}

	db, err := store.Open(ctx, dbURL, dbConns)
	if err != nil {
		return err
	}
	defer db.Close()

	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		return fmt.Errorf("parse REDIS_URL: %w", err)
	}
	rdb := redis.NewClient(redisOpts)
	defer rdb.Close()
	q, err := queue.Open(ctx, rdb, "deliveries")
	if err != nil {
		return err
	}

	logsConn, err := ops.DialLogs(logsAddr)
	if err != nil {
		return err
	}
	defer logsConn.Close()

	w, err := worker.New(cfg, db, q,
		queue.NewSlots(rdb, perEndpoint, cfg.RequestTimeout+10*time.Second),
		logsv1.NewDeliveryLogsClient(logsConn),
		safehttp.NewClient(cfg.RequestTimeout, allowPrivate))
	if err != nil {
		return err
	}

	slog.Info("worker started", "name", cfg.Name, "concurrency", cfg.Concurrency)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { w.Run(ctx); return nil })
	g.Go(func() error {
		return ops.Serve(ctx, opsAddr, ops.Handler(func(ctx context.Context) error {
			return errors.Join(db.Ping(ctx), rdb.Ping(ctx).Err())
		}))
	})
	return g.Wait()
}
