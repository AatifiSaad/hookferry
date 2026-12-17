// Command logs runs the gRPC service that stores delivery attempts in MongoDB.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/config"
	"hookferry/internal/logs"
	"hookferry/internal/ops"
)

func main() { ops.Main("logs", run) }

func run(ctx context.Context) error {
	var env config.Loader
	addr := env.String("ADDR", ":50051")
	opsAddr := env.String("OPS_ADDR", ":9090")
	mongoURL := env.Required("MONGO_URL")
	dbName := env.String("MONGO_DATABASE", "hookferry")
	keepFor := env.Duration("KEEP_LOGS_FOR", 30*24*time.Hour)
	if err := env.Err(); err != nil {
		return err
	}

	client, err := mongo.Connect(options.Client().ApplyURI(mongoURL).SetServerSelectionTimeout(10 * time.Second))
	if err != nil {
		return fmt.Errorf("connect to MongoDB: %w", err)
	}
	defer client.Disconnect(context.WithoutCancel(ctx))

	svc := logs.New(client.Database(dbName))
	if err := svc.EnsureIndexes(ctx, keepFor); err != nil {
		return err
	}

	srv := grpc.NewServer(grpc.KeepaliveParams(keepalive.ServerParameters{
		// Closing connections now and then makes clients look up DNS again and
		// notice replicas that were added by autoscaling.
		MaxConnectionAge:      2 * time.Minute,
		MaxConnectionAgeGrace: 10 * time.Second,
	}))
	logsv1.RegisterDeliveryLogsServer(srv, svc)

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	slog.Info("logs started", "addr", addr)
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return srv.Serve(lis) })
	g.Go(func() error { <-ctx.Done(); srv.GracefulStop(); return nil })
	g.Go(func() error {
		return ops.Serve(ctx, opsAddr, ops.Handler(func(ctx context.Context) error {
			return client.Ping(ctx, nil)
		}))
	})
	return g.Wait()
}
