// Command api serves the public REST API.
package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/api"
	"hookferry/internal/config"
	"hookferry/internal/ops"
	"hookferry/internal/queue"
	"hookferry/internal/store"
)

func main() { ops.Main("api", run) }

func run(ctx context.Context) error {
	var env config.Loader
	addr := env.String("ADDR", ":8080")
	opsAddr := env.String("OPS_ADDR", ":9090")
	dbURL := env.Required("DATABASE_URL")
	dbConns := env.Int("DATABASE_MAX_CONNS", 20)
	redisURL := env.Required("REDIS_URL")
	logsAddr := env.Required("LOGS_ADDR")
	adminToken := env.Required("ADMIN_TOKEN")
	rate := env.Int("RATE_LIMIT_PER_SECOND", 100)
	burst := env.Int("RATE_LIMIT_BURST", 200)
	allowHTTP := env.Bool("ALLOW_PRIVATE_TARGETS", false)
	if err := env.Err(); err != nil {
		return err
	}
	if rate < 1 || burst < 1 {
		return fmt.Errorf("RATE_LIMIT_PER_SECOND and RATE_LIMIT_BURST must be at least 1")
	}

	db, err := store.Open(ctx, dbURL, dbConns)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		return fmt.Errorf("parse REDIS_URL: %w", err)
	}
	// Without this, go-redis ignores the short deadline set by the rate limiter.
	redisOpts.ContextTimeoutEnabled = true
	rdb := redis.NewClient(redisOpts)
	defer rdb.Close()

	logsConn, err := ops.DialLogs(logsAddr)
	if err != nil {
		return err
	}
	defer logsConn.Close()

	srv := api.New(db, logsv1.NewDeliveryLogsClient(logsConn),
		queue.NewRateLimiter(rdb, rate, burst), adminToken, allowHTTP)

	slog.Info("api started", "addr", addr)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return ops.Serve(ctx, addr, srv.Handler()) })
	// Only PostgreSQL decides readiness. Without Redis or the logs service the
	// API can still accept events, so it should keep getting traffic.
	g.Go(func() error { return ops.Serve(ctx, opsAddr, ops.Handler(db.Ping)) })
	return g.Wait()
}
