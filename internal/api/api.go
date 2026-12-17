// Package api is the public REST API.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	logsv1 "hookferry/gen/logs/v1"
	"hookferry/internal/queue"
	"hookferry/internal/store"
)

const maxBody = 256 << 10 // 256 KB

var httpSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "hookferry_http_seconds",
	Help:    "API response time.",
	Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
}, []string{"route", "status"})

type Server struct {
	store      *store.Store
	logs       logsv1.DeliveryLogsClient
	limiter    *queue.RateLimiter
	adminToken string
	// allowHTTP accepts http:// endpoint URLs. For local development only.
	allowHTTP bool
}

func New(s *store.Store, logs logsv1.DeliveryLogsClient, limiter *queue.RateLimiter, adminToken string, allowHTTP bool) *Server {
	return &Server{store: s, logs: logs, limiter: limiter, adminToken: adminToken, allowHTTP: allowHTTP}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/accounts", s.createAccount)

	mux.HandleFunc("POST /v1/endpoints", s.auth(s.createEndpoint))
	mux.HandleFunc("GET /v1/endpoints", s.auth(s.listEndpoints))
	mux.HandleFunc("DELETE /v1/endpoints/{id}", s.auth(s.disableEndpoint))

	mux.HandleFunc("POST /v1/events", s.auth(s.createEvent))
	mux.HandleFunc("GET /v1/events/{id}", s.auth(s.getEvent))

	mux.HandleFunc("GET /v1/deliveries", s.auth(s.listDeliveries))
	mux.HandleFunc("GET /v1/deliveries/{id}", s.auth(s.getDelivery))
	mux.HandleFunc("GET /v1/deliveries/{id}/attempts", s.auth(s.listAttempts))
	mux.HandleFunc("POST /v1/deliveries/{id}/retry", s.auth(s.retryDelivery))
	return observe(mux)
}

// accountHandler is a handler that already knows which account is calling.
type accountHandler func(w http.ResponseWriter, r *http.Request, accountID string)

// auth checks the API key. Every store call below takes the account ID from
// here, so one account can never read or change another account's data.
func (s *Server) auth(next accountHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, ok := bearer(r)
		if !ok {
			fail(w, http.StatusUnauthorized, "send your API key as: Authorization: Bearer <key>")
			return
		}
		acc, err := s.store.AccountByKey(r.Context(), key)
		if errors.Is(err, store.ErrNotFound) {
			fail(w, http.StatusUnauthorized, "invalid API key")
			return
		}
		if err != nil {
			internalError(w, r, err)
			return
		}
		next(w, r, acc.ID)
	}
}

func bearer(r *http.Request) (string, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return token, ok && token != ""
}

func (s *Server) isAdmin(r *http.Request) bool {
	token, _ := bearer(r)
	// Comparing in constant time avoids leaking how much of a guess was right.
	return s.adminToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.adminToken)) == 1
}

// rateLimited answers the request itself and returns true when the account is
// over its limit.
func (s *Server) rateLimited(w http.ResponseWriter, r *http.Request, accountID string) bool {
	ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
	defer cancel()
	ok, wait, err := s.limiter.Allow(ctx, accountID)
	if err != nil {
		// Redis is down. Accepting events matters more than limiting them, and
		// PostgreSQL alone is enough to accept one.
		slog.Warn("rate limiter unavailable, allowing request", "error", err)
		return false
	}
	if ok {
		return false
	}
	w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
	fail(w, http.StatusTooManyRequests, "too many requests")
	return true
}

// readJSON decodes the body into v, or answers with an error and returns false.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields() // catches typos such as "event_type"
	err := dec.Decode(v)
	if err == nil {
		if _, extra := dec.Token(); extra != io.EOF {
			err = errors.New("body must contain a single JSON object")
		}
	}
	var tooBig *http.MaxBytesError
	switch {
	case err == nil:
		return true
	case errors.As(err, &tooBig):
		fail(w, http.StatusRequestEntityTooLarge, "body is larger than 256 KB")
	default:
		fail(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
	}
	return false
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("could not write response", "error", err)
	}
}

func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// storeError maps errors from the store to HTTP answers.
func storeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		fail(w, http.StatusNotFound, "not found")
	case errors.Is(err, store.ErrKeyReused):
		fail(w, http.StatusConflict, err.Error())
	case errors.Is(err, store.ErrBadPayload):
		fail(w, http.StatusBadRequest, err.Error())
	default:
		internalError(w, r, err)
	}
}

// internalError logs the real cause but never shows it to the caller.
func internalError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return // the caller has gone away
	}
	slog.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	fail(w, http.StatusInternalServerError, "internal error")
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// observe measures every request.
func observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		// The mux fills in r.Pattern. Using the pattern and not the path keeps
		// the number of metric series small, since paths contain IDs.
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		httpSeconds.WithLabelValues(route, strconv.Itoa(rec.status)).Observe(time.Since(start).Seconds())
	})
}
