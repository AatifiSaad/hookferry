package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"hookferry/internal/safehttp"
	"hookferry/internal/signing"
	"hookferry/internal/store"
)

// maxSavedBody limits how much of a response is kept in the logs.
const maxSavedBody = 4 << 10

type response struct {
	store.Result
	headers   map[string]string
	body      string
	duration  time.Duration
	permanent bool // trying again cannot help
}

func (r response) ok() bool { return r.Error == "" }

// send makes one signed request to the customer's endpoint.
func (w *Worker) send(ctx context.Context, o store.Outgoing) response {
	start := time.Now()
	r := w.post(ctx, o)
	r.duration = time.Since(start)
	r.Error = clean(r.Error)
	r.body = clean(r.body)
	return r
}

func (w *Worker) post(ctx context.Context, o store.Outgoing) response {
	body, err := json.Marshal(struct {
		ID        string          `json:"id"`
		Type      string          `json:"type"`
		CreatedAt time.Time       `json:"created_at"`
		Data      json.RawMessage `json:"data"`
	}{o.EventID, o.EventType, o.EventCreatedAt.UTC(), o.Payload})
	if err != nil {
		return failed(err, true)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.URL, bytes.NewReader(body))
	if err != nil {
		return failed(err, true)
	}
	now := time.Now()
	sig, err := signing.Sign(o.Secret, o.EventID, now, body)
	if err != nil {
		return failed(err, true)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hookferry/1.0")
	// The ID stays the same on every retry, so receivers can ignore repeats.
	req.Header.Set(signing.HeaderID, o.EventID)
	req.Header.Set(signing.HeaderTimestamp, strconv.FormatInt(now.Unix(), 10))
	req.Header.Set(signing.HeaderSignature, sig)

	resp, err := w.client.Do(req)
	if err != nil {
		return failed(err, errors.Is(err, safehttp.ErrBlockedAddress))
	}
	defer resp.Body.Close()
	saved, _ := io.ReadAll(io.LimitReader(resp.Body, maxSavedBody))
	// Reading the rest lets the connection be reused for the next delivery.
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))

	r := response{
		Result:  store.Result{StatusCode: resp.StatusCode},
		headers: make(map[string]string, len(resp.Header)),
		body:    string(saved),
	}
	for k := range resp.Header {
		if k != "Set-Cookie" {
			r.headers[k] = clean(resp.Header.Get(k))
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		r.Error = fmt.Sprintf("endpoint answered with status %d", resp.StatusCode)
		// 410 Gone is how an endpoint says "stop sending me this".
		r.permanent = resp.StatusCode == http.StatusGone
	}
	return r
}

func failed(err error, permanent bool) response {
	// url.Error repeats the full URL, which may hold a token. Keep the cause.
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	return response{Result: store.Result{Error: err.Error()}, permanent: permanent}
}

// clean makes text from the outside world safe to store: PostgreSQL rejects NUL
// bytes and gRPC rejects invalid UTF-8.
func clean(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}
