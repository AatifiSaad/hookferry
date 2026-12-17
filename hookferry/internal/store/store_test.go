package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"hookferry/internal/store"
	"hookferry/internal/testenv"
)

var ctx = context.Background()

func setup(t *testing.T) (*store.Store, string) {
	t.Helper()
	s := testenv.Store(t)
	acc, _, err := s.CreateAccount(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	return s, acc.ID
}

func addEndpoint(t *testing.T, s *store.Store, acc string, types ...string) store.Endpoint {
	t.Helper()
	ep, err := s.CreateEndpoint(ctx, acc, "https://example.com/hook", "whsec_c2VjcmV0", types)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func addEvent(t *testing.T, s *store.Store, acc, typ string) store.Event {
	t.Helper()
	ev, _, err := s.CreateEvent(ctx, acc, typ, json.RawMessage(`{}`), "")
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestMigrateTwice(t *testing.T) {
	s := testenv.Store(t)
	if err := s.Migrate(ctx); err != nil {
		t.Errorf("second run failed: %v", err)
	}
}

func TestEventGoesToMatchingEndpoints(t *testing.T) {
	s, acc := setup(t)
	addEndpoint(t, s, acc)                  // every type
	addEndpoint(t, s, acc, "order.created") // match
	addEndpoint(t, s, acc, "user.deleted")  // no match
	off := addEndpoint(t, s, acc)
	if err := s.DisableEndpoint(ctx, acc, off.ID); err != nil {
		t.Fatal(err)
	}
	if ev := addEvent(t, s, acc, "order.created"); ev.Deliveries != 2 {
		t.Errorf("got %d deliveries, want 2", ev.Deliveries)
	}
}

func TestIdempotencyKey(t *testing.T) {
	s, acc := setup(t)
	addEndpoint(t, s, acc)

	first, created, err := s.CreateEvent(ctx, acc, "order.created", json.RawMessage(`{"a":1,"b":2}`), "key-1")
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	// Same content with different spacing and field order still counts as the same.
	again, created, err := s.CreateEvent(ctx, acc, "order.created", json.RawMessage(`{"b": 2, "a": 1}`), "key-1")
	if err != nil || created || again.ID != first.ID || again.Deliveries != 1 {
		t.Errorf("repeat: id=%s created=%v deliveries=%d err=%v", again.ID, created, again.Deliveries, err)
	}
	if _, _, err = s.CreateEvent(ctx, acc, "order.created", json.RawMessage(`{"a":2}`), "key-1"); !errors.Is(err, store.ErrKeyReused) {
		t.Errorf("different event: got %v, want ErrKeyReused", err)
	}
	other, _, _ := s.CreateAccount(ctx, "other")
	if _, created, err = s.CreateEvent(ctx, other.ID, "order.created", json.RawMessage(`{"a":2}`), "key-1"); err != nil || !created {
		t.Errorf("other account must be free to use the same key: created=%v err=%v", created, err)
	}
}

func TestIdempotencyKeyUnderRace(t *testing.T) {
	s, acc := setup(t)
	var wg sync.WaitGroup
	ids := make([]string, 20)
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ev, _, err := s.CreateEvent(ctx, acc, "order.created", json.RawMessage(`{}`), "same")
			if err != nil {
				t.Error(err)
			}
			ids[i] = ev.ID
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("got different events for one key: %v", ids)
		}
	}
}

// Many workers claim at the same time, and no delivery may be handed out twice.
func TestClaimDueNeverHandsOutTwice(t *testing.T) {
	s, acc := setup(t)
	addEndpoint(t, s, acc)
	const total = 200
	for range total {
		addEvent(t, s, acc, "order.created")
	}

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				jobs, err := s.ClaimDue(ctx, 7, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					seen[j.DeliveryID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	// A worker may find only locked rows and stop early, so collect the rest.
	rest, err := s.ClaimDue(ctx, total, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range rest {
		seen[j.DeliveryID]++
	}
	if len(seen) != total {
		t.Errorf("claimed %d deliveries, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n > 1 {
			t.Errorf("delivery %s was claimed %d times", id, n)
		}
	}
}

func TestOnlyOneWorkerCanFinishAnAttempt(t *testing.T) {
	s, acc := setup(t)
	addEndpoint(t, s, acc)
	addEvent(t, s, acc, "order.created")
	jobs, err := s.ClaimDue(ctx, 1, time.Minute)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs=%v err=%v", jobs, err)
	}
	a, err := s.StartAttempt(ctx, jobs[0], time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartAttempt(ctx, jobs[0], time.Minute, false); !errors.Is(err, store.ErrStale) {
		t.Errorf("a duplicate message started the attempt again: %v", err)
	}
	b, err := s.StartAttempt(ctx, jobs[0], time.Minute, true)
	if err != nil {
		t.Fatalf("a reclaimed message must be able to start again: %v", err)
	}
	if err := s.MarkDelivered(ctx, b, store.Result{StatusCode: 200}); err != nil {
		t.Fatal(err)
	}
	// The first worker was only slow, not dead. It must not undo the result.
	if err := s.ScheduleRetry(ctx, a, time.Second, store.Result{Error: "timeout"}); !errors.Is(err, store.ErrStale) {
		t.Errorf("got %v, want ErrStale", err)
	}
}

func TestListDeliveriesPages(t *testing.T) {
	s, acc := setup(t)
	addEndpoint(t, s, acc)
	for range 5 {
		addEvent(t, s, acc, "order.created")
	}
	seen := map[string]bool{}
	f := store.DeliveryFilter{Limit: 2}
	var pages []int
	for {
		ds, err := s.ListDeliveries(ctx, acc, f)
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, len(ds))
		for _, d := range ds {
			seen[d.ID] = true
		}
		if len(ds) < f.Limit {
			break
		}
		f.BeforeTime, f.BeforeID = ds[len(ds)-1].CreatedAt, ds[len(ds)-1].ID
	}
	if len(seen) != 5 || fmt.Sprint(pages) != "[2 2 1]" {
		t.Errorf("saw %d deliveries in pages %v", len(seen), pages)
	}
}

func TestAccountsAreSeparate(t *testing.T) {
	s, acc := setup(t)
	ep := addEndpoint(t, s, acc)
	ev := addEvent(t, s, acc, "order.created")
	ds, err := s.ListDeliveries(ctx, acc, store.DeliveryFilter{EventID: ev.ID, Limit: 10})
	if err != nil || len(ds) != 1 {
		t.Fatalf("deliveries=%v err=%v", ds, err)
	}

	other, _, err := s.CreateAccount(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DisableEndpoint(ctx, other.ID, ep.ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("disable endpoint: got %v, want ErrNotFound", err)
	}
	if _, err := s.Event(ctx, other.ID, ev.ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("read event: got %v, want ErrNotFound", err)
	}
	if _, err := s.Delivery(ctx, other.ID, ds[0].ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("read delivery: got %v, want ErrNotFound", err)
	}
	if _, err := s.Delivery(ctx, acc, "not-a-uuid"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("bad id: got %v, want ErrNotFound", err)
	}
}
