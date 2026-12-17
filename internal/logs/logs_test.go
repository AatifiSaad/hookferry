package logs_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/logs"
	"hookferry/internal/testenv"
)

func TestRecordAndList(t *testing.T) {
	ctx := context.Background()
	svc := logs.New(testenv.Mongo(t))
	for range 2 { // must be safe to run on every start
		if err := svc.EnsureIndexes(ctx, 24*time.Hour); err != nil {
			t.Fatal(err)
		}
	}

	attempts := []*logsv1.Attempt{
		{DeliveryId: "d1", AttemptNumber: 2, StatusCode: 200, ResponseBody: "ok",
			ResponseHeaders: map[string]string{"X-Trace.Id": "abc"}, AttemptedAt: timestamppb.Now()},
		{DeliveryId: "d1", AttemptNumber: 1, Error: "connection refused", AttemptedAt: timestamppb.Now()},
		{DeliveryId: "d1", AttemptNumber: 1, Error: "connection refused", AttemptedAt: timestamppb.Now()}, // repeated
		{DeliveryId: "d2", AttemptNumber: 1, StatusCode: 500, AttemptedAt: timestamppb.Now()},
	}
	for _, a := range attempts {
		if _, err := svc.RecordAttempt(ctx, &logsv1.RecordAttemptRequest{Attempt: a}); err != nil {
			t.Fatal(err)
		}
	}

	resp, err := svc.ListAttempts(ctx, &logsv1.ListAttemptsRequest{DeliveryId: "d1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Attempts) != 2 {
		t.Fatalf("got %d attempts, want 2", len(resp.Attempts))
	}
	first, second := resp.Attempts[0], resp.Attempts[1]
	if first.AttemptNumber != 1 || first.Error != "connection refused" || first.StatusCode != 0 {
		t.Errorf("unexpected first attempt: %v", first)
	}
	if second.AttemptNumber != 2 || second.StatusCode != 200 || second.ResponseBody != "ok" || second.ResponseHeaders["X-Trace.Id"] != "abc" {
		t.Errorf("unexpected second attempt: %v", second)
	}
}

func TestRejectsMissingFields(t *testing.T) {
	_, err := new(logs.Service).RecordAttempt(context.Background(), &logsv1.RecordAttemptRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("got %v, want InvalidArgument", err)
	}
}
