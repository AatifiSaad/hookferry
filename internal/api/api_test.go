package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/queue"
	"hookferry/internal/testenv"
)

type fakeLogs struct {
	logsv1.DeliveryLogsClient
	err error
}

func (f *fakeLogs) ListAttempts(context.Context, *logsv1.ListAttemptsRequest, ...grpc.CallOption) (*logsv1.ListAttemptsResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &logsv1.ListAttemptsResponse{Attempts: []*logsv1.Attempt{{AttemptNumber: 1, StatusCode: 200}}}, nil
}

type env struct {
	t    *testing.T
	h    http.Handler
	logs *fakeLogs
}

func setup(t *testing.T, burst int) *env {
	t.Helper()
	logs := &fakeLogs{}
	s := New(testenv.Store(t), logs, queue.NewRateLimiter(testenv.Redis(t), 1, burst), "admin-secret", false)
	return &env{t, s.Handler(), logs}
}

// call sends a request and decodes the answer into out when out is not nil.
func (e *env) call(method, path, token, body string, want int, out any, headers ...string) *httptest.ResponseRecorder {
	e.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	if w.Code != want {
		e.t.Fatalf("%s %s: got status %d, want %d: %s", method, path, w.Code, want, w.Body)
	}
	if out != nil {
		if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
			e.t.Fatalf("%s %s: %v in %s", method, path, err, w.Body)
		}
	}
	return w
}

func (e *env) account() string {
	e.t.Helper()
	var acc struct {
		APIKey string `json:"api_key"`
	}
	e.call("POST", "/v1/accounts", "admin-secret", `{"name":"Acme"}`, 201, &acc)
	return acc.APIKey
}

type list struct {
	Data []struct {
		ID     string
		Status string
		Secret string
	}
	NextCursor string `json:"next_cursor"`
}

func TestEventFlow(t *testing.T) {
	e := setup(t, 100)
	key := e.account()

	var ep struct{ ID, Secret string }
	e.call("POST", "/v1/endpoints", key, `{"url":"https://example.com/hook","event_types":["order.created"]}`, 201, &ep)
	if !strings.HasPrefix(ep.Secret, "whsec_") {
		t.Errorf("secret is missing: %+v", ep)
	}
	var eps list
	e.call("GET", "/v1/endpoints", key, "", 200, &eps)
	if len(eps.Data) != 1 || eps.Data[0].Secret != "" {
		t.Errorf("the list must not show secrets: %+v", eps)
	}

	var ev struct {
		ID         string
		Deliveries int
	}
	e.call("POST", "/v1/events", key, `{"type":"order.created","data":{"n":1}}`, 202, &ev, "Idempotency-Key", "k1")
	if ev.Deliveries != 1 {
		t.Errorf("got %d deliveries, want 1", ev.Deliveries)
	}
	e.call("POST", "/v1/events", key, `{"type":"order.created","data":{"n":1}}`, 200, nil, "Idempotency-Key", "k1")
	e.call("POST", "/v1/events", key, `{"type":"order.created","data":{"n":2}}`, 409, nil, "Idempotency-Key", "k1")
	e.call("GET", "/v1/events/"+ev.ID, key, "", 200, nil)

	var ds list
	e.call("GET", "/v1/deliveries?status=pending&limit=1&event_id="+ev.ID, key, "", 200, &ds)
	if len(ds.Data) != 1 || ds.NextCursor == "" {
		t.Fatalf("unexpected deliveries: %+v", ds)
	}
	var next list
	e.call("GET", "/v1/deliveries?cursor="+ds.NextCursor, key, "", 200, &next)
	if len(next.Data) != 0 {
		t.Errorf("second page should be empty: %+v", next)
	}

	d := "/v1/deliveries/" + ds.Data[0].ID
	e.call("GET", d, key, "", 200, nil)
	e.call("GET", d+"/attempts", key, "", 200, nil)
	e.call("POST", d+"/retry", key, "", 404, nil) // only dead deliveries can be retried
	e.logs.err = errors.New("down")
	e.call("GET", d+"/attempts", key, "", 503, nil)

	// Another account sees none of this.
	other := e.account()
	e.call("GET", d, other, "", 404, nil)
	e.call("GET", d+"/attempts", other, "", 404, nil)
	e.call("DELETE", "/v1/endpoints/"+ep.ID, other, "", 404, nil)

	e.call("DELETE", "/v1/endpoints/"+ep.ID, key, "", 204, nil)
}

func TestAuth(t *testing.T) {
	e := setup(t, 100)
	e.call("POST", "/v1/accounts", "wrong", `{"name":"x"}`, 401, nil)
	e.call("GET", "/v1/endpoints", "", "", 401, nil)
	e.call("GET", "/v1/endpoints", "hf_wrong", "", 401, nil)
}

func TestValidation(t *testing.T) {
	e := setup(t, 100)
	key := e.account()
	tests := []struct {
		name, path, body string
		want             int
	}{
		{"http url", "/v1/endpoints", `{"url":"http://example.com"}`, 400},
		{"not a url", "/v1/endpoints", `{"url":"example"}`, 400},
		{"url with password", "/v1/endpoints", `{"url":"https://a:b@example.com"}`, 400},
		{"bad event type", "/v1/endpoints", `{"url":"https://example.com","event_types":["Order Created"]}`, 400},
		{"unknown field", "/v1/endpoints", `{"url":"https://example.com","event_type":"a"}`, 400},
		{"not json", "/v1/events", `hello`, 400},
		{"two objects", "/v1/events", `{"type":"a","data":1}{}`, 400},
		{"missing type", "/v1/events", `{"data":{}}`, 400},
		{"missing data", "/v1/events", `{"type":"a.b"}`, 400},
		{"NUL character", "/v1/events", `{"type":"a.b","data":"\u0000"}`, 400},
		{"too large", "/v1/events", `{"type":"a.b","data":"` + strings.Repeat("x", maxBody) + `"}`, 413},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			(&env{t, e.h, e.logs}).call("POST", tt.path, key, tt.body, tt.want, nil)
		})
	}
	e.call("GET", "/v1/deliveries?limit=abc", key, "", 400, nil)
	e.call("GET", "/v1/deliveries?cursor=abc", key, "", 400, nil)
	e.call("GET", "/v1/deliveries/not-a-uuid", key, "", 404, nil)
}

func TestRateLimit(t *testing.T) {
	e := setup(t, 3)
	key := e.account()
	for range 3 {
		e.call("POST", "/v1/events", key, `{"type":"a.b","data":1}`, 202, nil)
	}
	w := e.call("POST", "/v1/events", key, `{"type":"a.b","data":1}`, 429, nil)
	if w.Header().Get("Retry-After") == "" {
		t.Error("Retry-After header is missing")
	}
	// The limit is per account.
	e.call("POST", "/v1/events", e.account(), `{"type":"a.b","data":1}`, 202, nil)
}
