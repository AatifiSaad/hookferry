// Package testenv connects tests to real databases. Tests are skipped when the
// matching variable is not set, so "go test ./..." always works.
package testenv

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"hookferry/internal/queue"
	"hookferry/internal/store"
)

func unique(prefix string) string { return fmt.Sprintf("%s_%x", prefix, rand.Uint64()) }

func need(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Skipf("set %s to run this test", key)
	}
	return v
}

// Store returns a migrated store in its own schema, so tests never see each
// other's rows even though Go runs packages in parallel.
func Store(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	u, err := url.Parse(need(t, "TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	schema := unique("test")
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, err := store.Open(ctx, u.String(), 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Close()
		conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		conn.Close(ctx)
	})
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func Redis(t *testing.T) *redis.Client {
	t.Helper()
	opts, err := redis.ParseURL(need(t, "TEST_REDIS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

// Queue returns a queue on a stream of its own.
func Queue(t *testing.T, rdb *redis.Client) *queue.Queue {
	t.Helper()
	stream := unique("test")
	q, err := queue.Open(context.Background(), rdb, stream)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Del(context.Background(), stream) })
	return q
}

func Mongo(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(need(t, "TEST_MONGO_URL")))
	if err != nil {
		t.Fatal(err)
	}
	db := client.Database(unique("test"))
	t.Cleanup(func() {
		db.Drop(context.Background())
		client.Disconnect(context.Background())
	})
	return db
}
