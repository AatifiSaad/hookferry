// Command loadtest sends events through a running system, receives the webhooks
// itself, and checks that every one arrived with a valid signature.
//
// Kill workers while it runs to see that nothing is lost.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"hookferry/internal/signing"
)

var (
	apiURL      = flag.String("api", "http://localhost:8080", "API address")
	adminToken  = flag.String("admin-token", os.Getenv("ADMIN_TOKEN"), "admin token of the API")
	listen      = flag.String("listen", ":9999", "address to receive webhooks on")
	publicURL   = flag.String("public-url", "http://localhost:9999", "how the workers reach this program")
	events      = flag.Int("events", 2000, "events to send")
	endpoints   = flag.Int("endpoints", 5, "endpoints per event")
	concurrency = flag.Int("concurrency", 20, "parallel senders")
	failRate    = flag.Float64("fail-rate", 0, "share of webhooks to answer with an error, 0 to 1")
	latency     = flag.Duration("latency", 20*time.Millisecond, "how long the receiver takes to answer")
	timeout     = flag.Duration("timeout", 5*time.Minute, "give up after this long without finishing")
)

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "FAILED:", err)
		os.Exit(1)
	}
}

func run() error {
	rc := &receiver{seen: map[string]int{}, secrets: map[string]string{}}
	mux := http.NewServeMux()
	mux.Handle("POST /hook/{endpoint}", rc)
	failed := make(chan error, 1)
	go func() { failed <- http.ListenAndServe(*listen, mux) }()

	client := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *concurrency}}
	var acc struct {
		APIKey string `json:"api_key"`
	}
	if err := call(client, *adminToken, "/v1/accounts", "", map[string]string{"name": "load test"}, &acc); err != nil {
		return fmt.Errorf("create account: %w", err)
	}
	for i := range *endpoints {
		name := strconv.Itoa(i)
		var ep struct {
			Secret string `json:"secret"`
		}
		if err := call(client, acc.APIKey, "/v1/endpoints", "", map[string]string{"url": *publicURL + "/hook/" + name}, &ep); err != nil {
			return fmt.Errorf("create endpoint: %w", err)
		}
		rc.secrets[name] = ep.Secret
	}

	want := *events * *endpoints
	fmt.Printf("Sending %d events to %d endpoints (%d deliveries)\n", *events, *endpoints, want)

	start := time.Now()
	accepted := make([]time.Duration, *events)
	var next atomic.Int64
	var wg sync.WaitGroup
	var sendErr atomic.Pointer[error]
	for range *concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= *events || sendErr.Load() != nil {
					return
				}
				body := map[string]any{
					"type": "order.created",
					"data": map[string]any{"order": i, "sent_at": time.Now().UnixNano()},
				}
				t := time.Now()
				// The key makes it safe for call to try again after an error.
				if err := call(client, acc.APIKey, "/v1/events", fmt.Sprintf("load-%d", i), body, nil); err != nil {
					sendErr.Store(&err)
					return
				}
				accepted[i] = time.Since(t)
			}
		}()
	}
	wg.Wait()
	if err := sendErr.Load(); err != nil {
		return fmt.Errorf("send event: %w", *err)
	}
	sending := time.Since(start)

	deadline := time.After(*timeout)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
wait:
	for rc.unique() < want {
		select {
		case err := <-failed:
			return fmt.Errorf("receiver: %w", err)
		case <-deadline:
			break wait
		case <-tick.C:
		}
	}
	total := time.Since(start)

	rc.mu.Lock()
	defer rc.mu.Unlock()
	fmt.Printf(`
Accepting events
  rate              %.0f events/s
  latency           p50 %s   p99 %s

Delivering webhooks
  delivered         %d of %d
  rate              %.0f deliveries/s
  end to end        p50 %s   p99 %s
  errors injected   %d
  received twice    %d
  bad signatures    %d
`,
		float64(*events)/sending.Seconds(), pct(accepted, 50), pct(accepted, 99),
		len(rc.seen), want, float64(len(rc.seen))/total.Seconds(),
		pct(rc.times, 50), pct(rc.times, 99), rc.injected, rc.repeats, rc.badSignatures)

	if len(rc.seen) < want {
		return fmt.Errorf("%d webhooks are missing after %s", want-len(rc.seen), *timeout)
	}
	if rc.badSignatures > 0 {
		return errors.New("some signatures were wrong")
	}
	return nil
}

type receiver struct {
	mu            sync.Mutex
	secrets       map[string]string
	seen          map[string]int // successful answers by endpoint and event
	times         []time.Duration
	injected      int
	repeats       int
	badSignatures int
}

func (rc *receiver) unique() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return len(rc.seen)
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("endpoint")
	body, _ := io.ReadAll(r.Body)
	time.Sleep(*latency)

	rc.mu.Lock()
	defer rc.mu.Unlock()
	err := signing.Verify(rc.secrets[name], r.Header.Get(signing.HeaderID), r.Header.Get(signing.HeaderTimestamp),
		r.Header.Get(signing.HeaderSignature), body, time.Now(), 5*time.Minute)
	if err != nil {
		rc.badSignatures++
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	if rand.Float64() < *failRate {
		rc.injected++
		http.Error(w, "injected error", http.StatusInternalServerError)
		return
	}
	key := name + "/" + r.Header.Get(signing.HeaderID)
	rc.seen[key]++
	if rc.seen[key] > 1 {
		rc.repeats++
		return
	}
	var msg struct {
		Data struct {
			SentAt int64 `json:"sent_at"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &msg) == nil {
		rc.times = append(rc.times, time.Since(time.Unix(0, msg.Data.SentAt)))
	}
}

// call sends a POST request. It waits and tries again when it is rate limited or the
// API is briefly unavailable.
func call(client *http.Client, token, path, key string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var last error
	for try := range 10 {
		if try > 0 {
			time.Sleep(time.Duration(try) * 200 * time.Millisecond)
		}
		req, err := http.NewRequest(http.MethodPost, *apiURL+path, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := client.Do(req)
		if err != nil {
			last = err
			continue
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case err != nil:
			last = err
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			last = fmt.Errorf("status %d: %s", resp.StatusCode, b)
		case resp.StatusCode >= 400:
			return fmt.Errorf("status %d: %s", resp.StatusCode, b)
		case out == nil:
			return nil
		default:
			return json.Unmarshal(b, out)
		}
	}
	return last
}

func pct(d []time.Duration, p int) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(d))
	return s[min(len(s)*p/100, len(s)-1)].Round(100 * time.Microsecond)
}
