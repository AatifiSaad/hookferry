// Package store holds every PostgreSQL query. PostgreSQL is the source of truth
// for delivery state; Redis only carries work to the workers.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookferry/migrations"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrKeyReused means an idempotency key came back with a different event.
	ErrKeyReused = errors.New("idempotency key was already used for a different event")
	// ErrBadPayload means the JSON is valid but PostgreSQL cannot store it.
	ErrBadPayload = errors.New("data contains a value that cannot be stored, such as \\u0000")
	// ErrStale means another worker already handled this attempt.
	ErrStale = errors.New("delivery was already handled")
)

type Store struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL. maxConns limits connections from this process.
func Open(ctx context.Context, url string, maxConns int) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = int32(maxConns)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate applies migration files that have not run yet, in name order.
func (s *Store) Migrate(ctx context.Context) error {
	files, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Several API replicas can start together. The lock makes the others
		// wait, and it is released when the transaction ends.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(727274)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
			name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		for _, name := range files {
			var done bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)`, name).Scan(&done); err != nil {
				return err
			}
			if done {
				continue
			}
			sql, err := fs.ReadFile(migrations.FS, name)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("migration %s: %w", name, err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1)`, name); err != nil {
				return err
			}
		}
		return nil
	})
}

type Account struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateAccount returns the new account and its API key. The key cannot be
// read again later, because only its hash is saved.
func (s *Store) CreateAccount(ctx context.Context, name string) (Account, string, error) {
	b := make([]byte, 24)
	rand.Read(b)
	key := "hf_" + hex.EncodeToString(b)
	a := Account{Name: name}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO accounts (name, api_key_hash) VALUES ($1, $2) RETURNING id, created_at`,
		name, hashKey(key)).Scan(&a.ID, &a.CreatedAt)
	return a, key, err
}

// AccountByKey finds the account that owns an API key.
func (s *Store) AccountByKey(ctx context.Context, key string) (Account, error) {
	var a Account
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, created_at FROM accounts WHERE api_key_hash = $1`,
		hashKey(key)).Scan(&a.ID, &a.Name, &a.CreatedAt)
	return a, notFound(err)
}

// A plain SHA-256 is fine here because keys are long and random. Passwords,
// which people choose, would need a slow hash such as bcrypt or Argon2.
func hashKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

type Endpoint struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	Secret     string    `json:"secret,omitempty"`
	EventTypes []string  `json:"event_types"`
	Active     bool      `json:"active"`
	CreatedAt  time.Time `json:"created_at"`
}

func (s *Store) CreateEndpoint(ctx context.Context, accountID, url, secret string, eventTypes []string) (Endpoint, error) {
	if eventTypes == nil {
		eventTypes = []string{}
	}
	e := Endpoint{URL: url, Secret: secret, EventTypes: eventTypes, Active: true}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO endpoints (account_id, url, secret, event_types)
		 VALUES ($1, $2, $3, $4) RETURNING id, created_at`,
		accountID, url, secret, eventTypes).Scan(&e.ID, &e.CreatedAt)
	return e, err
}

// ListEndpoints leaves the secrets out; they are shown only at creation.
func (s *Store) ListEndpoints(ctx context.Context, accountID string) ([]Endpoint, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, url, event_types, active, created_at
		 FROM endpoints WHERE account_id = $1 ORDER BY created_at DESC, id`, accountID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Endpoint, error) {
		var e Endpoint
		err := r.Scan(&e.ID, &e.URL, &e.EventTypes, &e.Active, &e.CreatedAt)
		return e, err
	})
}

// DisableEndpoint keeps the row so that old deliveries still make sense.
func (s *Store) DisableEndpoint(ctx context.Context, accountID, id string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE endpoints SET active = false WHERE id = $1 AND account_id = $2`, id, accountID)
	if err != nil {
		return notFound(err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

type Event struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	CreatedAt  time.Time       `json:"created_at"`
	Deliveries int             `json:"deliveries"`
}

// CreateEvent saves an event and one delivery per matching endpoint in a single
// transaction, so an accepted event can never be missing its deliveries. created
// is false when the idempotency key had already been used for the same event.
func (s *Store) CreateEvent(ctx context.Context, accountID, typ string, payload json.RawMessage, key string) (e Event, created bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		e = Event{Type: typ, Payload: payload}
		err := tx.QueryRow(ctx,
			`INSERT INTO events (account_id, type, payload, idempotency_key)
			 VALUES ($1, $2, $3, NULLIF($4, ''))
			 ON CONFLICT (account_id, idempotency_key) DO NOTHING
			 RETURNING id, created_at`,
			accountID, typ, payload, key).Scan(&e.ID, &e.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			var same bool
			err := tx.QueryRow(ctx,
				`SELECT id, created_at, type = $3 AND payload = $4::jsonb,
				        (SELECT count(*) FROM deliveries d WHERE d.event_id = events.id)
				 FROM events WHERE account_id = $1 AND idempotency_key = $2`,
				accountID, key, typ, payload).Scan(&e.ID, &e.CreatedAt, &same, &e.Deliveries)
			if err == nil && !same {
				return ErrKeyReused
			}
			return err
		}
		if err != nil {
			return err
		}
		created = true
		tag, err := tx.Exec(ctx,
			`INSERT INTO deliveries (account_id, event_id, endpoint_id)
			 SELECT account_id, $2, id FROM endpoints
			 WHERE account_id = $1 AND active
			   AND (event_types = '{}' OR $3 = ANY (event_types))`,
			accountID, e.ID, typ)
		e.Deliveries = int(tag.RowsAffected())
		return err
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "22P05" || pgErr.Code == "22003") {
		err = ErrBadPayload // a NUL character, or a number too large for jsonb
	}
	return e, created, err
}

func (s *Store) Event(ctx context.Context, accountID, id string) (Event, error) {
	var e Event
	err := s.pool.QueryRow(ctx,
		`SELECT id, type, payload, created_at,
		        (SELECT count(*) FROM deliveries d WHERE d.event_id = events.id)
		 FROM events WHERE id = $1 AND account_id = $2`, id, accountID).
		Scan(&e.ID, &e.Type, &e.Payload, &e.CreatedAt, &e.Deliveries)
	return e, notFound(err)
}

// notFound turns "no rows" and "that is not a valid UUID" into ErrNotFound.
func notFound(err error) error {
	var pgErr *pgconn.PgError
	if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && pgErr.Code == "22P02") {
		return ErrNotFound
	}
	return err
}
