package api

import (
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/signing"
	"hookferry/internal/store"
)

var eventType = regexp.MustCompile(`^[a-z0-9_]+(\.[a-z0-9_]+)*$`)

func validEventType(s string) bool { return len(s) <= 100 && eventType.MatchString(s) }

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	if !s.isAdmin(r) {
		fail(w, http.StatusUnauthorized, "admin token required")
		return
	}
	var in struct {
		Name string `json:"name"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if in.Name = strings.TrimSpace(in.Name); in.Name == "" || len(in.Name) > 200 {
		fail(w, http.StatusBadRequest, "name must be 1 to 200 characters")
		return
	}
	acc, key, err := s.store.CreateAccount(r.Context(), in.Name)
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, struct {
		store.Account
		APIKey string `json:"api_key"`
	}{acc, key})
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request, accountID string) {
	var in struct {
		URL        string   `json:"url"`
		EventTypes []string `json:"event_types"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if msg := s.checkURL(in.URL); msg != "" {
		fail(w, http.StatusBadRequest, msg)
		return
	}
	if len(in.EventTypes) > 50 || slices.ContainsFunc(in.EventTypes, func(t string) bool { return !validEventType(t) }) {
		fail(w, http.StatusBadRequest, "event_types must hold at most 50 names like order.created")
		return
	}
	ep, err := s.store.CreateEndpoint(r.Context(), accountID, in.URL, signing.NewSecret(), in.EventTypes)
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, ep)
}

// checkURL returns a message when raw is not acceptable. Private addresses are
// blocked later, when the worker connects, because DNS can change in between.
func (s *Server) checkURL(raw string) string {
	u, err := url.Parse(raw)
	switch {
	case err != nil || u.Hostname() == "" || len(raw) > 2000:
		return "url must be a full URL such as https://example.com/webhooks"
	case u.User != nil:
		return "url must not contain a username or password"
	case u.Scheme == "https" || (u.Scheme == "http" && s.allowHTTP):
		return ""
	default:
		return "url must start with https://"
	}
}

func (s *Server) listEndpoints(w http.ResponseWriter, r *http.Request, accountID string) {
	eps, err := s.store.ListEndpoints(r.Context(), accountID)
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": eps})
}

func (s *Server) disableEndpoint(w http.ResponseWriter, r *http.Request, accountID string) {
	if err := s.store.DisableEndpoint(r.Context(), accountID, r.PathValue("id")); err != nil {
		storeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) createEvent(w http.ResponseWriter, r *http.Request, accountID string) {
	if s.rateLimited(w, r, accountID) {
		return
	}
	var in struct {
		Type string          `json:"type"`
		Data json.RawMessage `json:"data"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if !validEventType(in.Type) {
		fail(w, http.StatusBadRequest, "type must look like order.created")
		return
	}
	if len(in.Data) == 0 {
		fail(w, http.StatusBadRequest, "data is required")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) > 200 {
		fail(w, http.StatusBadRequest, "Idempotency-Key must be at most 200 characters")
		return
	}
	ev, created, err := s.store.CreateEvent(r.Context(), accountID, in.Type, in.Data, key)
	if err != nil {
		storeError(w, r, err)
		return
	}
	code := http.StatusAccepted // accepted now, delivered in the background
	if !created {
		code = http.StatusOK // a repeat of an event we already have
	}
	writeJSON(w, code, ev)
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request, accountID string) {
	ev, err := s.store.Event(r.Context(), accountID, r.PathValue("id"))
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) listDeliveries(w http.ResponseWriter, r *http.Request, accountID string) {
	q := r.URL.Query()
	f := store.DeliveryFilter{Status: q.Get("status"), EventID: q.Get("event_id"), Limit: 50}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			fail(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
		f.Limit = n
	}
	if v := q.Get("cursor"); v != "" {
		var ok bool
		if f.BeforeTime, f.BeforeID, ok = parseCursor(v); !ok {
			fail(w, http.StatusBadRequest, "invalid cursor")
			return
		}
	}
	ds, err := s.store.ListDeliveries(r.Context(), accountID, f)
	if err != nil {
		storeError(w, r, err)
		return
	}
	out := map[string]any{"data": ds}
	if len(ds) == f.Limit {
		out["next_cursor"] = makeCursor(ds[len(ds)-1])
	}
	writeJSON(w, http.StatusOK, out)
}

func makeCursor(d store.Delivery) string {
	return base64.RawURLEncoding.EncodeToString([]byte(d.CreatedAt.Format(time.RFC3339Nano) + "|" + d.ID))
}

func parseCursor(s string) (time.Time, string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return time.Time{}, "", false
	}
	at, id, ok := strings.Cut(string(b), "|")
	t, err := time.Parse(time.RFC3339Nano, at)
	return t, id, ok && id != "" && err == nil
}

func (s *Server) getDelivery(w http.ResponseWriter, r *http.Request, accountID string) {
	d, err := s.store.Delivery(r.Context(), accountID, r.PathValue("id"))
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

type attempt struct {
	Number          int32             `json:"number"`
	URL             string            `json:"url"`
	StatusCode      int32             `json:"status_code,omitempty"`
	Error           string            `json:"error,omitempty"`
	ResponseHeaders map[string]string `json:"response_headers,omitempty"`
	ResponseBody    string            `json:"response_body,omitempty"`
	DurationMS      int64             `json:"duration_ms"`
	AttemptedAt     time.Time         `json:"attempted_at"`
}

func (s *Server) listAttempts(w http.ResponseWriter, r *http.Request, accountID string) {
	// Check ownership first: the logs service knows nothing about accounts.
	d, err := s.store.Delivery(r.Context(), accountID, r.PathValue("id"))
	if err != nil {
		storeError(w, r, err)
		return
	}
	resp, err := s.logs.ListAttempts(r.Context(), &logsv1.ListAttemptsRequest{DeliveryId: d.ID, Limit: 200})
	if err != nil {
		slog.Error("logs service failed", "error", err)
		fail(w, http.StatusServiceUnavailable, "delivery logs are temporarily unavailable")
		return
	}
	out := make([]attempt, 0, len(resp.Attempts))
	for _, a := range resp.Attempts {
		out = append(out, attempt{
			Number: a.AttemptNumber, URL: a.Url, StatusCode: a.StatusCode, Error: a.Error,
			ResponseHeaders: a.ResponseHeaders, ResponseBody: a.ResponseBody,
			DurationMS: a.DurationMs, AttemptedAt: a.AttemptedAt.AsTime(),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) retryDelivery(w http.ResponseWriter, r *http.Request, accountID string) {
	id := r.PathValue("id")
	if err := s.store.RetryDead(r.Context(), accountID, id); err != nil {
		storeError(w, r, err)
		return
	}
	d, err := s.store.Delivery(r.Context(), accountID, id)
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, d)
}
