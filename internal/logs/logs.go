// Package logs is the delivery logs service. It stores one document per attempt
// in MongoDB and is the only code that knows MongoDB exists.
package logs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	logsv1 "hookferry/gen/logs/v1"
)

const (
	defaultLimit = 50
	maxLimit     = 200
)

var recorded = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "hookferry_attempts_recorded_total",
	Help: "Attempts written to MongoDB, by result.",
}, []string{"result"})

// attempt is the stored document. The response part differs from one customer to
// the next, which suits a document database.
type attempt struct {
	ID          string    `bson:"_id"`
	DeliveryID  string    `bson:"delivery_id"`
	EventID     string    `bson:"event_id"`
	EndpointID  string    `bson:"endpoint_id"`
	Number      int32     `bson:"attempt_number"`
	URL         string    `bson:"url"`
	Error       string    `bson:"error,omitempty"`
	Response    *response `bson:"response,omitempty"`
	DurationMS  int64     `bson:"duration_ms"`
	AttemptedAt time.Time `bson:"attempted_at"`
}

type response struct {
	StatusCode int32 `bson:"status_code"`
	// A list and not a map: header names may contain "." or "$", which are
	// awkward as field names in MongoDB.
	Headers []header `bson:"headers,omitempty"`
	Body    string   `bson:"body,omitempty"`
}

type header struct {
	Name  string `bson:"name"`
	Value string `bson:"value"`
}

type Service struct {
	logsv1.UnimplementedDeliveryLogsServer
	attempts *mongo.Collection
}

func New(db *mongo.Database) *Service {
	return &Service{attempts: db.Collection("attempts")}
}

// EnsureIndexes is safe to call on every start.
func (s *Service) EnsureIndexes(ctx context.Context, keepFor time.Duration) error {
	_, err := s.attempts.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "delivery_id", Value: 1}, {Key: "attempt_number", Value: 1}}},
		{
			// MongoDB deletes documents by itself once they pass this age.
			Keys:    bson.D{{Key: "attempted_at", Value: 1}},
			Options: options.Index().SetExpireAfterSeconds(int32(keepFor.Seconds())),
		},
	})
	if err != nil {
		return fmt.Errorf("create indexes: %w", err)
	}
	return nil
}

func (s *Service) RecordAttempt(ctx context.Context, req *logsv1.RecordAttemptRequest) (*logsv1.RecordAttemptResponse, error) {
	a := req.GetAttempt()
	if a.GetDeliveryId() == "" || a.GetAttemptNumber() < 1 {
		return nil, status.Error(codes.InvalidArgument, "delivery_id and attempt_number are required")
	}
	doc := attempt{
		// A fixed ID plus an upsert means recording twice is harmless.
		ID:          fmt.Sprintf("%s/%d", a.DeliveryId, a.AttemptNumber),
		DeliveryID:  a.DeliveryId,
		EventID:     a.EventId,
		EndpointID:  a.EndpointId,
		Number:      a.AttemptNumber,
		URL:         a.Url,
		Error:       a.Error,
		DurationMS:  a.DurationMs,
		AttemptedAt: a.AttemptedAt.AsTime(),
	}
	if a.AttemptedAt == nil {
		doc.AttemptedAt = time.Now()
	}
	if a.StatusCode != 0 {
		doc.Response = &response{StatusCode: a.StatusCode, Body: a.ResponseBody}
		for k, v := range a.ResponseHeaders {
			doc.Response.Headers = append(doc.Response.Headers, header{k, v})
		}
	}
	_, err := s.attempts.ReplaceOne(ctx, bson.D{{Key: "_id", Value: doc.ID}}, doc, options.Replace().SetUpsert(true))
	if err != nil {
		recorded.WithLabelValues("error").Inc()
		return nil, internal("save attempt", err)
	}
	recorded.WithLabelValues("ok").Inc()
	return &logsv1.RecordAttemptResponse{}, nil
}

func (s *Service) ListAttempts(ctx context.Context, req *logsv1.ListAttemptsRequest) (*logsv1.ListAttemptsResponse, error) {
	if req.GetDeliveryId() == "" {
		return nil, status.Error(codes.InvalidArgument, "delivery_id is required")
	}
	limit := int64(req.GetLimit())
	if limit <= 0 {
		limit = defaultLimit
	}
	cur, err := s.attempts.Find(ctx,
		bson.D{{Key: "delivery_id", Value: req.DeliveryId}},
		options.Find().SetSort(bson.D{{Key: "attempt_number", Value: 1}}).SetLimit(min(limit, maxLimit)))
	if err != nil {
		return nil, internal("find attempts", err)
	}
	var docs []attempt
	if err := cur.All(ctx, &docs); err != nil {
		return nil, internal("read attempts", err)
	}
	out := &logsv1.ListAttemptsResponse{}
	for _, d := range docs {
		a := &logsv1.Attempt{
			DeliveryId:    d.DeliveryID,
			EventId:       d.EventID,
			EndpointId:    d.EndpointID,
			AttemptNumber: d.Number,
			Url:           d.URL,
			Error:         d.Error,
			DurationMs:    d.DurationMS,
			AttemptedAt:   timestamppb.New(d.AttemptedAt),
		}
		if d.Response != nil {
			a.StatusCode = d.Response.StatusCode
			a.ResponseBody = d.Response.Body
			a.ResponseHeaders = make(map[string]string, len(d.Response.Headers))
			for _, h := range d.Response.Headers {
				a.ResponseHeaders[h.Name] = h.Value
			}
		}
		out.Attempts = append(out.Attempts, a)
	}
	return out, nil
}

// internal logs the real cause and sends the caller only a general message.
func internal(action string, err error) error {
	slog.Error(action, "error", err)
	return status.Error(codes.Internal, "could not "+action)
}
