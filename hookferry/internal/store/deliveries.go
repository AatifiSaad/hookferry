package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Delivery status values. The normal path is
//
//	pending -> queued -> sending -> delivered
//
// A failed attempt goes back to pending with a later due time, or to dead once
// it runs out of attempts.
const (
	StatusPending   = "pending"
	StatusQueued    = "queued"
	StatusSending   = "sending"
	StatusDelivered = "delivered"
	StatusDead      = "dead"
)

type Delivery struct {
	ID             string     `json:"id"`
	EventID        string     `json:"event_id"`
	EndpointID     string     `json:"endpoint_id"`
	Status         string     `json:"status"`
	Attempts       int        `json:"attempts"`
	NextAttemptAt  *time.Time `json:"next_attempt_at,omitempty"`
	LastStatusCode *int       `json:"last_status_code,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}

const deliveryColumns = `id, event_id, endpoint_id, status, attempts,
	CASE WHEN status = 'pending' THEN next_attempt_at END,
	last_status_code, last_error, created_at, finished_at`

func scanDelivery(r pgx.CollectableRow) (Delivery, error) {
	var d Delivery
	err := r.Scan(&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.Attempts,
		&d.NextAttemptAt, &d.LastStatusCode, &d.LastError, &d.CreatedAt, &d.FinishedAt)
	return d, err
}

type DeliveryFilter struct {
	Status  string
	EventID string
	Limit   int
	// BeforeTime and BeforeID come from the last row of the previous page.
	BeforeTime time.Time
	BeforeID   string
}

// ListDeliveries returns the newest deliveries first. It uses keyset pagination:
// unlike OFFSET, page 1000 costs the same as page 1.
func (s *Store) ListDeliveries(ctx context.Context, accountID string, f DeliveryFilter) ([]Delivery, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+deliveryColumns+` FROM deliveries
		 WHERE account_id = @account
		   AND (@status::text = '' OR status = @status)
		   AND (@event::uuid IS NULL OR event_id = @event)
		   AND (@before_id::uuid IS NULL OR (created_at, id) < (@before_time, @before_id))
		 ORDER BY created_at DESC, id DESC
		 LIMIT @limit`,
		pgx.NamedArgs{
			"account": accountID, "status": f.Status, "limit": f.Limit,
			"event": nullable(f.EventID), "before_id": nullable(f.BeforeID), "before_time": f.BeforeTime,
		})
	if err != nil {
		return nil, notFound(err)
	}
	ds, err := pgx.CollectRows(rows, scanDelivery)
	return ds, notFound(err)
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (s *Store) Delivery(ctx context.Context, accountID, id string) (Delivery, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+deliveryColumns+` FROM deliveries WHERE id = $1 AND account_id = $2`, id, accountID)
	if err != nil {
		return Delivery{}, notFound(err)
	}
	d, err := pgx.CollectExactlyOneRow(rows, scanDelivery)
	return d, notFound(err)
}

// RetryDead gives a dead delivery a fresh set of attempts. The attempts counter
// keeps going up, because workers use it to recognise old queue messages.
func (s *Store) RetryDead(ctx context.Context, accountID, id string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE deliveries
		 SET status = 'pending', next_attempt_at = now(), finished_at = NULL, retry_base = attempts
		 WHERE id = $1 AND account_id = $2 AND status = 'dead'`, id, accountID)
	if err != nil {
		return notFound(err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Job identifies one attempt of one delivery.
type Job struct {
	DeliveryID string
	Attempt    int // attempts already made when the job was queued
}

// ClaimDue marks up to limit due deliveries as queued and returns them.
//
// FOR UPDATE SKIP LOCKED lets every worker process run this at the same time:
// each one skips rows that another has locked instead of waiting for them.
// Rows whose lease ran out are due again too, so work that was lost in a crash
// is always picked up.
func (s *Store) ClaimDue(ctx context.Context, limit int, lease time.Duration) ([]Job, error) {
	rows, err := s.pool.Query(ctx,
		`UPDATE deliveries SET status = 'queued', next_attempt_at = now() + $2
		 WHERE id IN (
		     SELECT id FROM deliveries
		     WHERE status IN ('pending', 'queued', 'sending') AND next_attempt_at <= now()
		     ORDER BY next_attempt_at
		     LIMIT $1
		     FOR UPDATE SKIP LOCKED)
		 RETURNING id, attempts`, limit, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
}

// Release puts claimed jobs back when they could not be added to the queue.
func (s *Store) Release(ctx context.Context, jobs []Job) error {
	ids := make([]string, len(jobs))
	for i, j := range jobs {
		ids[i] = j.DeliveryID
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status = 'pending', next_attempt_at = now() + interval '1 second'
		 WHERE id = ANY ($1) AND status = 'queued'`, ids)
	return err
}

// Outgoing is everything a worker needs to send one request.
type Outgoing struct {
	DeliveryID     string
	EventID        string
	EventType      string
	EventCreatedAt time.Time
	Payload        []byte
	EndpointID     string
	URL            string
	Secret         string
	Active         bool
	Attempt        int // attempts already made
	RetryBase      int // attempts made before the last manual retry
}

// StartAttempt takes ownership of a job and loads its data in one round trip.
// It returns ErrStale when the job was already handled, which makes duplicate
// queue messages harmless. reclaimed is true when the message was taken over
// from a worker that stopped responding; only then may a delivery that is
// already being sent be started again.
func (s *Store) StartAttempt(ctx context.Context, j Job, lease time.Duration, reclaimed bool) (Outgoing, error) {
	var o Outgoing
	err := s.pool.QueryRow(ctx,
		`UPDATE deliveries d SET status = 'sending', next_attempt_at = now() + $3
		 FROM events ev, endpoints en
		 WHERE d.id = $1 AND d.attempts = $2
		   AND (d.status = 'queued' OR ($4 AND d.status = 'sending'))
		   AND ev.id = d.event_id AND en.id = d.endpoint_id
		 RETURNING d.id, ev.id, ev.type, ev.created_at, ev.payload,
		           en.id, en.url, en.secret, en.active, d.attempts, d.retry_base`,
		j.DeliveryID, j.Attempt, lease, reclaimed).
		Scan(&o.DeliveryID, &o.EventID, &o.EventType, &o.EventCreatedAt, &o.Payload,
			&o.EndpointID, &o.URL, &o.Secret, &o.Active, &o.Attempt, &o.RetryBase)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrStale
	}
	return o, err
}

// Result describes how an attempt ended.
type Result struct {
	StatusCode int    // 0 when no response arrived
	Error      string // empty on success
}

func (s *Store) MarkDelivered(ctx context.Context, o Outgoing, r Result) error {
	return s.finish(ctx, o, StatusDelivered, 0, r)
}

func (s *Store) MarkDead(ctx context.Context, o Outgoing, r Result) error {
	return s.finish(ctx, o, StatusDead, 0, r)
}

func (s *Store) ScheduleRetry(ctx context.Context, o Outgoing, in time.Duration, r Result) error {
	return s.finish(ctx, o, StatusPending, in, r)
}

// finish records an attempt. The WHERE clause acts as a fence: if two workers
// ever send the same attempt, only the first one to finish changes the row.
func (s *Store) finish(ctx context.Context, o Outgoing, status string, retryIn time.Duration, r Result) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE deliveries
		 SET status = $3::text, attempts = attempts + 1, next_attempt_at = now() + $4,
		     last_status_code = NULLIF($5::int, 0), last_error = NULLIF($6, ''),
		     finished_at = CASE WHEN $3::text = 'pending' THEN NULL ELSE now() END
		 WHERE id = $1 AND attempts = $2 AND status = 'sending'`,
		o.DeliveryID, o.Attempt, status, retryIn, r.StatusCode, r.Error)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStale
	}
	return nil
}

// Postpone delays a job without counting an attempt, because nothing was sent.
func (s *Store) Postpone(ctx context.Context, o Outgoing, in time.Duration) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE deliveries SET status = 'pending', next_attempt_at = now() + $3
		 WHERE id = $1 AND attempts = $2 AND status = 'sending'`,
		o.DeliveryID, o.Attempt, in)
	return err
}

// OldestDue says how long the most overdue delivery has been waiting. It is the
// best single number for "are the workers keeping up?".
func (s *Store) OldestDue(ctx context.Context) (time.Duration, error) {
	var seconds float64
	err := s.pool.QueryRow(ctx,
		`SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(next_attempt_at)), 0)::float8
		 FROM deliveries
		 WHERE status IN ('pending', 'queued', 'sending') AND next_attempt_at <= now()`).Scan(&seconds)
	return time.Duration(seconds * float64(time.Second)), err
}
